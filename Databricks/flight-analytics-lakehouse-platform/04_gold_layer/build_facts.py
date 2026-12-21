# Databricks notebook source
# DBTITLE 1,Build Gold Facts (Workflow Driver)
# MAGIC %md
# MAGIC # Build Gold Facts (Workflow Driver)
# MAGIC
# MAGIC Builds the GOLD fact tables from the Silver CDC tables, driven entirely by 01_config/fact_config.json. For each configured fact it reads only rows newer than the last-load watermark from the Silver CDC table, LEFT JOINs the configured gold dimensions to attach their surrogate keys, and MERGE-upserts into the fact table (matching on the configured merge keys). Widgets: `entities` (comma-separated, empty = all) and `backfill_refresh` (empty = incremental).

# COMMAND ----------

# DBTITLE 1,IMPORTS
# MAGIC %md
# MAGIC ## IMPORTS

# COMMAND ----------

# Imports: Spark SQL functions, the Delta table API (DeltaTable)
# for the final MERGE upsert, and json for the config file
import json
from pyspark.sql.functions import *
from delta.tables import DeltaTable

# COMMAND ----------

# DBTITLE 1,0. PARAMETERS
# MAGIC %md
# MAGIC # **0. PARAMETERS (WIDGETS / JOB PARAMETERS)**

# COMMAND ----------

# ==================================================
# PARAMETERS (set via widgets / job parameters)
#   entities         : comma-separated entities to build
#                      (empty = all entities in fact_config.json)
#   backfill_refresh : set a timestamp to force a full backfill
#                      (applied to every entity built)
# ==================================================
dbutils.widgets.text("entities", "", "Comma-separated entities (empty = all)")
dbutils.widgets.text("backfill_refresh", "", "Backfill watermark (empty = incremental)")

ENTITIES_PARAMETER = dbutils.widgets.get("entities")
BACKFILL_REFRESH = dbutils.widgets.get("backfill_refresh")

# COMMAND ----------

# DBTITLE 1,1. LOAD FACT CONFIGURATION
# MAGIC %md
# MAGIC # **1. LOAD FACT CONFIGURATION**

# COMMAND ----------


# ==================================================
# 01_config/fact_config.json drives this notebook:
#   - global   : catalog + source (silver) and target
#                (gold) schemas
#   - per fact : source CDC table, target fact table,
#                business columns, CDC column, dimension
#                joins (table, alias, joining keys,
#                surrogate key) and merge keys
# ==================================================
FACT_CONFIG_FILE_PATH = "/Workspace/Users/rohanhrk1999@gmail.com/flight-analytics-lakehouse-platform/01_config/fact_config.json"

with open(FACT_CONFIG_FILE_PATH, "r") as fact_config_file:
    fact_config = json.load(fact_config_file)

# Entities to build: the widget value if provided, otherwise every configured entity
if len(ENTITIES_PARAMETER.strip()) == 0:
    ENTITIES_TO_BUILD = sorted(fact_config["entities"])
else:
    ENTITIES_TO_BUILD = [entity.strip() for entity in ENTITIES_PARAMETER.split(",") if entity.strip()]

    # Fail fast on entities that are not configured
    unknown_entities = [entity for entity in ENTITIES_TO_BUILD if entity not in fact_config["entities"]]
    if unknown_entities:
        raise ValueError(
            f"Unknown entities: {', '.join(unknown_entities)}. "
            f"Valid entities: {', '.join(sorted(fact_config['entities']))}"
        )

print(f"Entities to build: {', '.join(ENTITIES_TO_BUILD)}")


# COMMAND ----------

# DBTITLE 1,2. FACT BUILDER FUNCTION
# MAGIC %md
# MAGIC # **2. FACT BUILDER FUNCTION**

# COMMAND ----------

def build_incremental_fact_query(
    catalog_name,
    target_schema_name,
    business_columns,
    dimensions,
    source_table_full_name,
    cdc_column,
    last_load_timestamp
):
    """Build the incremental SQL query for one fact entity.

    SELECTs the fact's business columns from the Silver CDC
    table, LEFT JOINs every configured dimension to pick up
    its surrogate key (the natural keys are used in the
    joins only), and filters to rows newer than the
    last-load watermark.
    """
    fact_alias = "b"

    # Fact business columns
    fact_columns = [f"{fact_alias}.{column} AS {column}" for column in business_columns]

    # One LEFT JOIN per dimension, attaching its surrogate key
    join_clauses = []
    for dim in dimensions:
        dim_table = dim["dimension_table"]
        dim_alias = dim["alias"]
        joining_keys = dim["joining_keys"]
        surrogate_key = dim["surrogate_key"]

        fact_columns.append(f"{dim_alias}.{surrogate_key} AS {surrogate_key}")

        joining_condition = " AND ".join(
            f"{dim_alias}.{key} = {fact_alias}.{key}" for key in joining_keys
        )

        join_clauses.append(f"""
            LEFT JOIN {catalog_name}.{target_schema_name}.{dim_table} AS {dim_alias}
            ON {joining_condition}
        """)

    fact_columns_string = ",\n".join(fact_columns)
    join_clause = "\n".join(join_clauses)

    # Incremental filter: only rows processed after the watermark
    where_clause = f"{fact_alias}.{cdc_column} > '{last_load_timestamp}'"

    query = f"""
        SELECT
            {fact_columns_string}
        FROM
            {source_table_full_name} AS {fact_alias}
        {join_clause}
        WHERE
            {where_clause}
    """.strip()

    return query

def build_fact(spark, entity, fact_config, backfill_refresh=""):
    """Build the GOLD fact for one entity from its Silver CDC table.

    Watermark → incremental fact query (LEFT JOINs attach the
    dimension surrogate keys) → MERGE upsert into the fact table.
    """
    if entity not in fact_config["entities"]:
        raise ValueError(
            f"Unknown entity '{entity}'. Valid entities: {', '.join(sorted(fact_config['entities']))}"
        )

    entity_config = fact_config["entities"][entity]

    # ---- Entity metadata from the configuration file ----
    catalog_name = fact_config["catalog_name"]
    source_schema_name = fact_config["source_schema_name"]
    target_schema_name = fact_config["target_schema_name"]
    
    source_table_name = entity_config["source_table_name"]
    source_table_full_name = f"{catalog_name}.{source_schema_name}.{source_table_name}"
    target_table_name = entity_config["target_table_name"]
    target_table_full_name = f"{catalog_name}.{target_schema_name}.{target_table_name}"
    
    business_columns = entity_config["business_columns"]
    cdc_column = entity_config["cdc_column"]
    merge_keys = entity_config["merge_keys"]
    dimensions = entity_config["dimensions"]

    # MERGE matches rows on the configured merge keys — the fact's
    # grain (booking_date + the three dimension surrogate keys)
    merge_condition = " AND ".join(f"tar.{key} = src.{key}" for key in merge_keys)

    print(
        f"Building '{target_table_full_name}' from "
        f"'{source_table_full_name}' (entity: '{entity}')"
    )

    # ==================================================
    # 1. LAST LOAD TIMESTAMP (WATERMARK)
    # ==================================================
    # Incremental run: the newest CDC value already stored in
    # the fact table. Missing table or a set backfill_refresh
    # starts from scratch (the 1900 default pulls everything).

    if len(backfill_refresh) == 0:
        if spark.catalog.tableExists(target_table_full_name):
            last_load_timestamp = (
                spark.sql(f"""
                            SELECT MAX({cdc_column})
                            FROM {target_table_full_name}
                          """).collect()[0][0]
            )
        else:
            last_load_timestamp = "1900-01-01 00:00:00"
    else:
        last_load_timestamp = backfill_refresh

    # ==================================================
    # 2. BUILD AND RUN THE INCREMENTAL FACT QUERY
    # ==================================================

    fact_query = build_incremental_fact_query(
        catalog_name,
        target_schema_name,
        business_columns,
        dimensions,
        source_table_full_name,
        cdc_column,
        last_load_timestamp
    )

    fact_df = spark.sql(fact_query)

    # ==================================================
    # 3. UPSERT INTO THE FACT TABLE
    # ==================================================
    # MERGE on the merge keys; a source row only overwrites the
    # stored row if its CDC value is newer. The very first
    # build creates the table (append + saveAsTable).

    if spark.catalog.tableExists(target_table_full_name):
        target_delta_table = DeltaTable.forName(spark, target_table_full_name)

        (
            target_delta_table.alias("tar")
            .merge(
                fact_df.alias("src"),
                merge_condition,
            )
            .whenMatchedUpdateAll(condition=f"src.{cdc_column} >= tar.{cdc_column}")
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        (
            fact_df.write
            .format("delta")
            .mode("append")
            .saveAsTable(target_table_full_name)
        )
   



# COMMAND ----------

# DBTITLE 1,3. BUILD FACTS
# MAGIC %md
# MAGIC # **3. BUILD FACTS (FOR LOOP)**

# COMMAND ----------

# Build every configured fact, one entity at a time
for entity in ENTITIES_TO_BUILD:
    build_fact(spark, entity, fact_config, BACKFILL_REFRESH)
