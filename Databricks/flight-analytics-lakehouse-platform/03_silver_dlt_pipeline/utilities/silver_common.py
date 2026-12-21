# ==================================================
# SILVER COMMON UTILITIES
# Flight Analytics lakehouse — silver SDP pipeline
#
# Shared building blocks for the silver layer of the
# Lakeflow Spark Declarative Pipeline. The per-entity
# transformation files (transformations/silver_*.py)
# call register_entity() (section 8) to build the full
# silver flow for one entity:
#
#   bronze volume → validated records (private) →
#   accepted silver history + quarantine rejects →
#   AUTO CDC table (silver.<entity>_cdc)
#
# Pipeline-level configuration (catalog, schemas,
# bronze volume) comes from Spark conf set in the
# pipeline settings (get_pipeline_config, section 1).
# ==================================================

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# ==================================================
# 1. PIPELINE CONFIGURATION
# Reads the pipeline-level Spark conf (set in the
# pipeline settings) and returns it as a dict.
# Every other function in this file derives paths
# and table names from this configuration.
# ==================================================

def get_pipeline_config(spark):
    """Return the pipeline configuration from Spark conf."""
    return {
        "environment": spark.conf.get("environment"),
        "catalog_name": spark.conf.get("catalog_name"),
        "bronze_schema": spark.conf.get("bronze_schema"),
        "bronze_volume": spark.conf.get("bronze_volume"),
        "silver_schema": spark.conf.get("silver_schema"),
        "quarantine_schema": spark.conf.get("quarantine_schema")
    }

# ==================================================
# 2. BRONZE SOURCE PATH
# Builds the Bronze volume path holding the Delta
# output of one entity (written by the bronze
# incremental_ingestion notebook):
# /Volumes/<catalog>/<bronze_schema>/<bronze_volume>/<entity>
# ==================================================

def get_bronze_path(spark, entity):
    """Return the Bronze volume path for one entity."""
    config = get_pipeline_config(spark)

    return (
        f"/Volumes/{config['catalog_name']}/"
        f"{config['bronze_schema']}/"
        f"{config['bronze_volume']}/"
        f"{entity}"
    )

# ==================================================
# 3. INCREMENTAL BRONZE READ
# Streaming read of the entity's Bronze Delta data —
# each pipeline update processes only the newly
# landed Bronze rows (no full re-scan).
# ==================================================

def read_bronze(spark, entity):
    """Return a streaming DataFrame over the entity's Bronze data."""
    bronze_path = get_bronze_path(spark, entity)

    return (
        spark.readStream
        .format("delta")
        .load(bronze_path)
    )

# ==================================================
# 4. TARGET TABLE NAMES
# Fully-qualified names of the three tables the
# silver flow creates for one entity:
#   silver_table     : accepted event history (silver.<entity>)
#   cdc_table        : latest-per-key view (silver.<entity>_cdc)
#   quarantine_table : rejected records (quarantine.<entity>)
# ==================================================

def get_target_tables(spark, entity):
    """Return the silver, CDC and quarantine table names for one entity."""
    config = get_pipeline_config(spark)

    catalog = config["catalog_name"]
    silver = config["silver_schema"]
    quarantine = config["quarantine_schema"]

    return {
        "silver_table": f"{catalog}.{silver}.{entity}",
        "cdc_table": f"{catalog}.{silver}.{entity}_cdc",
        "quarantine_table": f"{catalog}.{quarantine}.{entity}"
    }

# ==================================================
# 5. COMMON DATA CLEANSING
# Trims whitespace on the given columns and converts
# empty strings to NULL, so empty source values fail
# the NOT NULL quality rules instead of slipping
# through as blank strings.
# ==================================================

def clean_strings(df, columns):
    """Trim whitespace and turn empty strings into NULL."""
    
    for column in columns:
        df = df.withColumn(
            column,
            F.when(
                F.trim(F.col(column)) == "",
                F.lit(None)
            ).otherwise(
                F.trim(F.col(column))
            )
        )

    return df

# ==================================================
# 6. DATA QUALITY CLASSIFICATION
# Evaluates every quality rule and attaches:
#   _dq_failure_reasons : array of failed rule names
#   _dq_status         : VALID (no failures) / REJECTED
# A NULL rule result counts as a pass (coalesce → False
# means "did not fail"), and the null entries are
# filtered out of the failure array.
# ==================================================

def classify_records(df, rules):
    """Attach the _dq_status and _dq_failure_reasons columns."""

    # One expression per rule: the rule name if it failed, NULL if it passed
    failures = [
        F.when(
            ~F.coalesce(
                F.expr(condition),
                F.lit(False)
            ),
            F.lit(rule_name)
        )

        for rule_name, condition in rules.items()
    ]

    df = df.withColumn(
        "_dq_failure_reasons",
        F.filter(
            F.array(*failures),
            lambda reason: reason.isNotNull()
        )
    )

    df = df.withColumn(
        "_dq_status",
        F.when(
            F.size(F.col("_dq_failure_reasons")) == 0,
            F.lit("VALID")
        ).otherwise(
            F.lit("REJECTED")
        )
    )

    return df

# ==================================================
# 7. GENERATE CDC PAYLOAD
# Serializes the business columns of each record into
# the _cdc_payload JSON string. It serves as the last
# tie-breaker in the CDC sequencing (section 8.6) and
# keeps nulls (ignoreNullFields=false) so two records
# with identical timestamps still order deterministically.
# ==================================================

def generate_cdc_payload(df, business_columns):
    """Attach the _cdc_payload JSON column."""
    df = df.withColumn(
        "_cdc_payload",
        F.to_json(
            F.struct(
                *[
                    F.col(column)
                    for column in business_columns
                ]
            ),
            options={"ignoreNullFields": "false"}
        )
    )

    return df

# ==================================================
# 8. REGISTER ENTITY PIPELINE
# Registers the complete silver flow for ONE entity
# in the pipeline. Called from each per-entity file
# (transformations/silver_*.py).
#
# Parameters:
#   spark            : the pipeline SparkSession
#   entity           : entity name (airports, flights, ...)
#   primary_key      : business key used for CDC matching
#   business_columns : columns that make up a silver record
#   transformations  : {column: SQL expression} applied on read
#   quality_rules    : {rule_name: SQL boolean condition}
#   scd_type         : SCD type of the CDC table (default 1)
# ==================================================

def register_entity(
    spark,
    entity,
    primary_key,
    business_columns,
    transformations,
    quality_rules,
    scd_type=1
):
    validation_table = f"_validated_{entity}"
    cdc_source_view = f"_cdc_source_{entity}"

    tables = get_target_tables(spark, entity)
    silver_table = tables["silver_table"]
    cdc_table = tables["cdc_table"]
    quarantine_table = tables["quarantine_table"]
    
    # Quality rules for this entity, plus a standard rule:
    # records with rescued (schema-mismatched) data are rejected
    rules = {
        "no_rescued_data": "_rescued_data IS NULL",
        **quality_rules
    }

    # ----------------------------------------------
    # 8.1 VALIDATION STREAMING TABLE (private)
    # Reads Bronze incrementally, keeps a raw JSON
    # snapshot (_raw_payload), cleans strings, applies
    # the entity transformations, and classifies each
    # record as VALID or REJECTED. Private: not
    # published to the catalog — only 8.2/8.3 read it.
    # ----------------------------------------------

    @dp.table(
        name=validation_table,
        private=True,
        comment=f"Validated Bronze records for {entity}"
    )
    @dp.expect_all(rules)
    def validate_records():

        df = read_bronze(spark, entity)

        df = df.withColumn(
            "_raw_payload",
            F.to_json(
                F.struct(
                    *[
                        F.col(column)
                        for column in business_columns
                    ]
                ),
                options={"ignoreNullFields": "false"}
            )
        )

        df = clean_strings(df, business_columns)

        for column, expression in transformations.items():

            df = df.withColumn(
                column,
                F.expr(expression)
            )

        df = classify_records(df, rules)

        return df

    # ----------------------------------------------
    # 8.2 ACCEPTED SILVER STREAMING TABLE
    # Valid records only, with the helper columns
    # dropped: the clean silver history for the entity.
    # ----------------------------------------------

    @dp.table(
        name=silver_table,
        comment=f"Accepted Silver event history for {entity}"
    )
    def accepted_records():

        df = (
            spark.readStream
            .table(validation_table)
            .filter(F.col("_dq_status") == "VALID")
            .drop(
                "_raw_payload",
                "_rescued_data",
                "_dq_status",
                "_dq_failure_reasons"
            )
        )

        return df

    # ----------------------------------------------
    # 8.3 QUARANTINE STREAMING TABLE
    # Every REJECTED record, kept together with its
    # _dq_failure_reasons for inspection and possible
    # reprocessing.
    # ----------------------------------------------

    @dp.table(
        name=quarantine_table,
        comment=f"Rejected records for {entity}"
    )
    def rejected_records():

        df = (
            spark.readStream
            .table(validation_table)
            .filter(F.col("_dq_status") == "REJECTED")
        )

        return df

    # ----------------------------------------------
    # 8.4 PREPARE CDC SOURCE (temporary view)
    # Re-streams the accepted silver table and attaches
    # the _cdc_payload JSON. expect_or_fail stops the
    # pipeline if _processed_at is NULL — the CDC
    # sequencing depends on it.
    # ----------------------------------------------

    @dp.temporary_view(
        name=cdc_source_view
    )
    @dp.expect_or_fail(
        "valid_cdc_sequence",
        "_processed_at IS NOT NULL"
    )
    def prepare_cdc_source():

        df = spark.readStream.table(silver_table)

        df = generate_cdc_payload(df, business_columns)

        return df

    # ----------------------------------------------
    # 8.5 CREATE AUTO CDC TARGET
    # The streaming table that 8.6 fills: the
    # latest-per-key view consumed by the gold layer
    # (silver.<entity>_cdc).
    # ----------------------------------------------

    dp.create_streaming_table(
        name=cdc_table,
        comment=f"AUTO CDC SCD Type {scd_type} records for {entity}"
    )

    # ----------------------------------------------
    # 8.6 APPLY AUTO CDC
    # Merges the silver stream into the CDC table:
    #   keys                    : rows match on the primary key
    #   sequence_by             : newest record wins; the file
    #                             metadata columns + _cdc_payload
    #                             break ties when _processed_at
    #                             is identical
    #   ignore_null_updates=False : nulls in a newer record
    #                             overwrite stored values
    #   except_column_list       : _cdc_payload is for
    #                             sequencing only, not stored
    #   stored_as_scd_type       : SCD 1 = keep the latest row
    # ----------------------------------------------

    dp.create_auto_cdc_flow(
        name=f"{entity}_auto_cdc_flow",
        target=cdc_table,
        source=cdc_source_view,
        keys=[primary_key],
        sequence_by=F.struct(
            F.col("_processed_at"),
            F.col("_source_file_modified_at"),
            F.col("_source_file_path"),
            F.col("_source_file"),
            F.col("_cdc_payload")
        ),
        ignore_null_updates=False,
        except_column_list=[
            "_cdc_payload"
        ],
        stored_as_scd_type=scd_type
    )