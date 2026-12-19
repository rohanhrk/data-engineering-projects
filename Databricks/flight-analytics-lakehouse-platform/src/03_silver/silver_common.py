from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# ==================================================
# 1. CONFIGURATION
# ==================================================

CATALOG = "flight_analytics_dev"

BRONZE_PATH = (
    f"/Volumes/{CATALOG}/bronze/landing_files"
)

# ==================================================
# 2. COMMON DATA CLEANSING
# ==================================================

def clean_strings(df, columns):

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
# 3. DATA QUALITY CLASSIFICATION
# ==================================================

def classify_records(df, rules):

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
            F.size("_dq_failure_reasons") == 0,
            F.lit("VALID")
        ).otherwise(
            F.lit("REJECTED")
        )
    )

    return df

# ==================================================
# 4. REGISTER ENTITY PIPELINE
# ==================================================

def register_entity(
    spark,
    entity,
    primary_key,
    business_columns,
    transformations,
    quality_rules
):

    source_path = f"{BRONZE_PATH}/{entity}"

    validation_table = f"_validated_{entity}"

    variants_table = f"_variants_{entity}"

    silver_table = f"{CATALOG}.silver.{entity}"

    current_table = f"{CATALOG}.silver.{entity}_current"

    quarantine_table = (
        f"{CATALOG}.quarantine.rejected_{entity}"
    )

    conflicts_table = (
        f"{CATALOG}.quarantine.conflicting_{entity}"
    )

    rules = {
        "no_rescued_data": "_rescued_data IS NULL",
        **quality_rules
    }

    # ----------------------------------------------
    # 4.1 VALIDATION STREAMING TABLE
    # ----------------------------------------------

    @dp.table(
        name=validation_table,
        private=True,
        comment=f"Validation dataset for {entity}"
    )
    @dp.expect_all(rules)
    def validate_records():

        df = (
            spark.readStream
            .format("delta")
            .load(source_path)
        )

        df = df.withColumn(
            "_raw_payload",
            F.to_json(
                F.struct(
                    *[
                        F.col(column)
                        for column in business_columns
                    ]
                )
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
    # 4.2 ACCEPTED SILVER STREAMING TABLE
    # ----------------------------------------------

    @dp.table(
        name=silver_table,
        comment=f"Accepted Silver events for {entity}"
    )
    def accepted_records():

        return (
            spark.readStream.table(validation_table)
            .filter(F.col("_dq_status") == "VALID")
            .drop(
                "_raw_payload",
                "_rescued_data",
                "_dq_status",
                "_dq_failure_reasons"
            )
        )

    # ----------------------------------------------
    # 4.3 QUARANTINE STREAMING TABLE
    # ----------------------------------------------

    @dp.table(
        name=quarantine_table,
        comment=f"Rejected source events for {entity}"
    )
    def rejected_records():

        return (
            spark.readStream.table(validation_table)
            .filter(F.col("_dq_status") == "REJECTED")
        )

    # ----------------------------------------------
    # 4.4 REMOVE IDENTICAL BUSINESS DUPLICATES
    # ----------------------------------------------

    @dp.materialized_view(
        name=variants_table,
        private=True
    )
    def deduplicated_variants():
        df = (
            spark.read.table(silver_table)
            .groupBy(*business_columns)
            .agg(
                F.count("*").alias("_event_count"),
                F.min("_ingestion_timestamp").alias(
                    "_first_ingested_at"
                ),
                F.max("_ingestion_timestamp").alias(
                    "_last_ingested_at"
                )
            )
        )

        window = Window.partitionBy(primary_key)

        df = df.withColumn(
            "_variant_count",
            F.count("*").over(window)
        )

        return df

    # ----------------------------------------------
    # 4.5 GOLD-READY CURRENT DATASET
    # ----------------------------------------------

    @dp.materialized_view(
        name=current_table,
        comment=f"Unambiguous business records for {entity}"
    )
    def current_records():
        df = (
            spark.read.table(variants_table)
            .filter(F.col("_variant_count") == 1)
            .drop("_variant_count")
        )
        return df

    # ----------------------------------------------
    # 4.6 CONFLICTING BUSINESS RECORDS
    # ----------------------------------------------

    @dp.materialized_view(
        name=conflicts_table,
        comment=f"Conflicting business keys for {entity}"
    )
    def conflicting_records():
        df = (
            spark.read.table(variants_table)
            .filter(F.col("_variant_count") > 1)
            .withColumn(
                "_dq_failure_reason",
                F.lit("CONFLICTING_BUSINESS_KEY")
            )
        )
