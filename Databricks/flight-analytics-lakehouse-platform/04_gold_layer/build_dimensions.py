# Databricks notebook source
# DBTITLE 1,Build All Gold Dimensions (Workflow Driver)
# MAGIC %md
# MAGIC # Build All Gold Dimensions (Workflow Driver)
# MAGIC
# MAGIC Loads every GOLD dimension table in one pass: reads `01_config/dim_config.json`, loops over each entity (airports, passengers, flights, bookings) with a `for` loop, and builds each dimension from its Silver CDC table using the same incremental upsert flow as `dim_builder`. A failing entity does not stop the loop; a summary table is displayed at the end.

# COMMAND ----------

# DBTITLE 1,Imports header
# MAGIC %md
# MAGIC ## IMPORTS

# COMMAND ----------

# DBTITLE 1,Imports
# Imports: Spark SQL functions, the Delta table API (DeltaTable)
# for the final MERGE upsert, and json for the config file
import json
from pyspark.sql.functions import *
from delta.tables import DeltaTable

# COMMAND ----------

# DBTITLE 1,Parameters header
# MAGIC %md
# MAGIC # **0. PARAMETERS (WIDGETS / JOB PARAMETERS)**

# COMMAND ----------

# DBTITLE 1,Parameters (widgets)
# ==================================================
# PARAMETERS (set via widgets / job parameters)
#   entities         : comma-separated entities to build
#                      (empty = all entities in dim_config.json)
#   backfill_refresh : set a timestamp to force a full backfill
#                      (applied to every entity built)
# ==================================================
dbutils.widgets.text("entities", "", "Comma-separated entities (empty = all)")
dbutils.widgets.text("backfill_refresh", "", "Backfill watermark (empty = incremental)")

ENTITIES_PARAMETER = dbutils.widgets.get("entities")
BACKFILL_REFRESH = dbutils.widgets.get("backfill_refresh")

# COMMAND ----------

# DBTITLE 1,Config header
# MAGIC %md
# MAGIC # **1. LOAD DIMENSION CONFIGURATION**

# COMMAND ----------

# DBTITLE 1,Load dimension configuration
# ==================================================
# LOAD THE ENTITY METADATA FROM THE CONFIGURATION FILE
# 01_config/dim_config.json holds the metadata for every
# source table (bookings_cdc, airports_cdc, flights_cdc, ...)
# ==================================================
DIM_CONFIG_FILE_PATH = "/Workspace/Users/rohanhrk1999@gmail.com/flight-analytics-lakehouse-platform/01_config/dim_config.json"

with open(DIM_CONFIG_FILE_PATH, "r") as dim_config_file:
    dim_config = json.load(dim_config_file)

# Entities to build: the widget value if provided, otherwise every configured entity
if len(ENTITIES_PARAMETER.strip()) == 0:
    ENTITIES_TO_BUILD = sorted(dim_config["entities"])
else:
    ENTITIES_TO_BUILD = [entity.strip() for entity in ENTITIES_PARAMETER.split(",") if entity.strip()]

    # Fail fast on entities that are not configured
    unknown_entities = [entity for entity in ENTITIES_TO_BUILD if entity not in dim_config["entities"]]
    if unknown_entities:
        raise ValueError(
            f"Unknown entities: {', '.join(unknown_entities)}. "
            f"Valid entities: {', '.join(sorted(dim_config['entities']))}"
        )

print(f"Entities to build: {', '.join(ENTITIES_TO_BUILD)}")

# COMMAND ----------

# DBTITLE 1,Function header
# MAGIC %md
# MAGIC # **2. DIMENSION BUILDER FUNCTION**

# COMMAND ----------

# DBTITLE 1,build_dimension function
# ==================================================
# build_dimension(): builds ONE gold dimension table
# from its silver CDC source, using the same incremental
# upsert flow as the dim_builder notebook
# ==================================================
def build_dimension(spark, entity, dim_config, backfill_refresh=""):
    """Build the GOLD dimension for one entity from its Silver CDC table."""
    if entity not in dim_config["entities"]:
        raise ValueError(
            f"Unknown entity '{entity}'. Valid entities: {', '.join(sorted(dim_config['entities']))}"
        )

    entity_config = dim_config["entities"][entity]

    # ---- Entity metadata from the configuration file ----
    catalog_name = dim_config["catalog_name"]
    source_schema_name = dim_config["source_schema_name"]
    source_table_name = entity_config["source_table_name"]
    business_columns = entity_config["business_columns"]
    cdc_column = entity_config["cdc_column"]
    surrogate_key_column = entity_config["surrogate_key_column"]
    target_schema_name = dim_config["target_schema_name"]
    target_table_name = entity_config["target_table_name"]
    joining_conditions = entity_config["joining_conditions"]
    target_table_full_name = f"{catalog_name}.{target_schema_name}.{target_table_name}"

    # ==================================================
    # 1. INCREMENTAL INGESTION
    # ==================================================

    # 1.1 Last load date (watermark)
    if len(backfill_refresh) == 0:
        # No table exists in the target location
        if not spark.catalog.tableExists(target_table_full_name):
            last_load_timestamp = "1900-01-01 00:00:00"
        # Table exists in the target location
        else:
            last_load_timestamp = spark.sql(f"""
                                  SELECT MAX({cdc_column}) as last_load_timestamp
                                  FROM {target_table_full_name}
                                  """).collect()[0][0]
    else:
        last_load_timestamp = backfill_refresh

    # 1.2 Business columns joined into a comma-separated string
    business_columns_string = ",".join(business_columns)

    # 1.3 Incremental source data: only records changed since the watermark
    source_df = spark.sql(f"""
                SELECT {business_columns_string}
                FROM {catalog_name}.{source_schema_name}.{source_table_name}
                WHERE {cdc_column} > '{last_load_timestamp}'
            """)

    # ==================================================
    # 2. LOADING THE EXISTING DIMENSION (TARGET)
    # ==================================================
    if spark.catalog.tableExists(target_table_full_name):
        # Business columns string for incremental
        business_columns_string_incremental = ", ".join(business_columns)
        target_df = spark.sql(f"""
                          SELECT {business_columns_string_incremental}, {surrogate_key_column}, _created_at, _updated_at
                          FROM {target_table_full_name}
                          """)
    else:
        # Empty typed scaffold (zero rows) for the very first run
        business_columns_string_init = ", ".join(f" '' AS {business_column} " for business_column in business_columns)
        dim_columns = f"""
                    {business_columns_string_init},
                    CAST('0' AS INT) AS {surrogate_key_column},
                    CAST('1900-01-01 00:00:00' AS TIMESTAMP) AS _created_at,
                    CAST('1900-01-01 00:00:00' AS TIMESTAMP) AS _updated_at
                    """
        target_df = spark.sql(f"""
                          SELECT {dim_columns} WHERE 1=0
                          """)

    # ==================================================
    # 3. JOINING SOURCE AND TARGET DATA
    # ==================================================
    # Register the incremental source and the existing target as temp views
    source_df.createOrReplaceTempView("src")
    target_df.createOrReplaceTempView("tar")

    # Join condition linking source records to existing dimension rows
    joining_condition_string = " AND ".join(
        f" src.{joining_condition} = tar.{joining_condition} " for joining_condition in joining_conditions
    )

    joined_df = spark.sql(f"""
                SELECT
                    src.*,
                    tar.{surrogate_key_column} AS {surrogate_key_column},
                    tar._created_at AS _created_at,
                    tar._updated_at AS _updated_at
                FROM src
                LEFT JOIN tar
                ON {joining_condition_string}
            """)

    # ==================================================
    # 4. IDENTIFYING OLD VS NEW RECORDS
    # ==================================================
    # Existing records
    old_records_df = joined_df.filter(col(surrogate_key_column).isNotNull())

    # New records
    new_records_df = joined_df.filter(col(surrogate_key_column).isNull())

    # ==================================================
    # 5. ENRICHING OLD AND NEW DFS
    # ==================================================

    # 5.1 Old records: refresh the _updated_at audit timestamp
    old_records_enriched_df = old_records_df.withColumn("_updated_at", current_timestamp())

    # 5.2 New records: surrogate keys continuing after the current max
    if spark.catalog.tableExists(target_table_full_name):
        max_surrogate_key = spark.sql(f"""
                                  SELECT MAX({surrogate_key_column}) as max_surrogate_key
                                  FROM {target_table_full_name}
                                  """).collect()[0][0]
    else:
        max_surrogate_key = 0

    new_records_enriched_df = (
        new_records_df.withColumn(
            surrogate_key_column,
            monotonically_increasing_id() + lit(max_surrogate_key) + lit(1)
        ).withColumn(
            "_created_at",
            current_timestamp()
        ).withColumn(
            "_updated_at",
            current_timestamp()
        )
    )

    # ==================================================
    # 6. UNION OF OLD AND NEW RECORDS
    # ==================================================
    unioned_df = old_records_enriched_df.unionByName(new_records_enriched_df)

    # ==================================================
    # 7. UPSERT
    # ==================================================
    #   - table exists -> MERGE on the surrogate key; update matched rows
    #     only when the incoming CDC record is newer than the stored one
    #   - first run    -> create the table by appending the full result
    if spark.catalog.tableExists(target_table_full_name):
        delta_target_table = DeltaTable.forName(spark, target_table_full_name)

        (
            delta_target_table.alias("tar").merge(
                unioned_df.alias("src"),
                f"tar.{surrogate_key_column} = src.{surrogate_key_column}"
            )
            .whenMatchedUpdateAll(condition=f"src.{cdc_column} >= tar.{cdc_column}")
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        (
            unioned_df.write
            .mode("append")
            .saveAsTable(target_table_full_name)
        )

    return {
        "entity": entity,
        "source_table": f"{catalog_name}.{source_schema_name}.{source_table_name}",
        "target_table": target_table_full_name,
        "last_load_timestamp": str(last_load_timestamp),
    }

# COMMAND ----------

# DBTITLE 1,Loop header
# MAGIC %md
# MAGIC # **3. BUILD ALL DIMENSIONS (FOR LOOP)**

# COMMAND ----------

# DBTITLE 1,Build all dimensions (for loop)
# ==================================================
# BUILD ALL DIMENSIONS FROM THE CONFIGURATION FILE
# A failing entity does not stop the loop: each
# entity's outcome is collected in build_results
# ==================================================
build_results = []

for entity in ENTITIES_TO_BUILD:
    print(f"Building dimension for '{entity}' ...")
    try:
        build_result = build_dimension(spark, entity, dim_config, BACKFILL_REFRESH)
        build_results.append((entity, "SUCCESS", build_result["target_table"]))
        print(f"SUCCESS : {build_result['target_table']} loaded")
    except Exception as build_error:
        build_results.append((entity, "FAILED", str(build_error)))
        print(f"FAILED  : {entity} - {build_error}")

# Summary of the workflow run
display(spark.createDataFrame(build_results, ["entity", "status", "detail"]))

# Fail the job run if any dimension failed (after every entity was attempted)
failed_entities = [result[0] for result in build_results if result[1] == "FAILED"]
if failed_entities:
    raise Exception(f"Dimension build failed for: {', '.join(failed_entities)}")

# COMMAND ----------

