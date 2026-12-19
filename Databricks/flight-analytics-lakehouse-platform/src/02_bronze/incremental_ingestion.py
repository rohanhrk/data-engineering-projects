from pyspark.sql.functions import col, current_timestamp

# ==================================================
# 1. INPUT PARAMETERS
# ==================================================

dbutils.widgets.text("catalog", "flight_analytics_dev")
dbutils.widgets.text("source_name", "customers")
dbutils.widgets.text("file_format", "csv")

catalog = dbutils.widgets.get("catalog")
source_name = dbutils.widgets.get("source_name")
file_format = dbutils.widgets.get("file_format").lower()

# ==================================================
# 2. DYNAMIC PATH CONFIGURATION
# ==================================================

source_path = (
    f"/Volumes/{catalog}/raw/landing_files/{source_name}/"
)

checkpoint_path = (
    f"/Volumes/{catalog}/monitoring/pipeline_state/"
    f"checkpoints/{source_name}/"
)

schema_path = (
    f"/Volumes/{catalog}/monitoring/pipeline_state/"
    f"schemas/{source_name}/"
)

target_path = f"{catalog}.bronze.{source_name}"

# ==================================================
# 3. DISPLAY INGESTION CONFIGURATION
# ==================================================

print(f"Catalog: {catalog}")
print(f"Source: {source_name}")
print(f"File Format: {file_format}")
print(f"Source Path: {source_path}")
print(f"Checkpoint Path: {checkpoint_path}")
print(f"Schema Path: {schema_path}")
print(f"Target Table: {target_path}")

# ==================================================
# 4. AUTO LOADER STREAMING INGESTION
# ==================================================

reader = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", file_format)
    .option("cloudFiles.schemaLocation", schema_path)
    .option("cloudFiles.schemaEvolutionMode", "rescue")
    .option("rescuedDataColumn", "_rescued_data")
)

if file_format == "csv":
    reader = reader.option("header", "true")

source_df = reader.load(source_path)

# ==================================================
# 5. ADD INGESTION METADATA
# ==================================================

bronze_df = (
    source_df
    .withColumn(
        "_ingestion_timestamp",
        current_timestamp()
    )
    .withColumn(
        "_source_file",
        col("_metadata.file_name")
    )
    .withColumn(
        "_source_file_path",
        col("_metadata.file_path")
    )
    .withColumn(
        "_source_file_modified_at",
        col("_metadata.file_modification_time")
    )
)

# ==================================================
# 6. WRITE INTO BRONZE DELTA TABLE
# ==================================================

query = (
    bronze_df.writeStream
    .format("delta")
    .outputMode("append")
    .trigger(once=True)
    .option("checkpointLocation", checkpoint_path)
    .option("path", target_path)
)

query.awaitTermination()

# ==================================================
# 7. INGESTION COMPLETION
# ==================================================

print(f"Ingestion completed successfully: {target_path}")