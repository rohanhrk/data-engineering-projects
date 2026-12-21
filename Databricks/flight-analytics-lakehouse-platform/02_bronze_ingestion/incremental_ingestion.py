# Databricks notebook source
# DBTITLE 1,Incremental Ingestion (Bronze Layer)
# MAGIC %md
# MAGIC # Incremental Ingestion (Bronze Layer)
# MAGIC
# MAGIC Ingests raw files for one source entity (passengers, airports, flights, bookings) from the raw landing volume into the Bronze Delta layer using Auto Loader with schema rescue, attaches ingestion metadata columns, and writes incrementally with an AvailableNow trigger. Paths are built dynamically from the `catalog`, `source_name` and `file_format` parameters, so the same notebook serves every source.

# COMMAND ----------

# MAGIC %md
# MAGIC # 0. IMPORTS

# COMMAND ----------

# Imports: column reference + current_timestamp for the
# ingestion metadata columns added in section 5
from pyspark.sql.functions import col, current_timestamp

# COMMAND ----------

# MAGIC %md
# MAGIC # 1. INPUT PARAMETERS

# COMMAND ----------

# ==================================================
# INPUT PARAMETERS (set via widgets / job parameters)
#   catalog     : Unity Catalog catalog
#   source_name : source entity to ingest
#                 (passengers, airports, flights, bookings)
#   file_format : landing file format (csv, json, ...)
# ==================================================
dbutils.widgets.text("catalog", "flight_analytics_dev")
dbutils.widgets.text("source_name", "bookings")
dbutils.widgets.text("file_format", "csv")

catalog = dbutils.widgets.get("catalog")
source_name = dbutils.widgets.get("source_name")
# Normalized to lower case so format checks are case-insensitive
file_format = dbutils.widgets.get("file_format").lower()

# COMMAND ----------

# MAGIC %md
# MAGIC # 2. DYNAMIC PATH CONFIGURATION

# COMMAND ----------

# ==================================================
# DYNAMIC PATH CONFIGURATION
# Volumes must already exist in the catalog:
#   raw.landing_files        : raw source files per entity
#   bronze.landing_files     : bronze Delta output per entity
#                             (the silver pipeline reads from here)
#   monitoring.pipeline_state: Auto Loader state
#                             (checkpoints + schemas)
# ==================================================

# Landing folder holding the raw files for this source
source_path = (
    f"/Volumes/{catalog}/raw/raw_file_volume/{source_name}/"
)

# Auto Loader checkpoint folder (incremental ingestion position)
checkpoint_path = (
    f"/Volumes/{catalog}/bronze/pipeline_state/"
    f"checkpoints/{source_name}/"
)

# Auto Loader inferred schema folder (schema evolution)
schema_path = (
    f"/Volumes/{catalog}/bronze/pipeline_state/"
    f"schemas/{source_name}/"
)

# Bronze Delta output location for this source
target_path = f"/Volumes/{catalog}/bronze/raw_data/{source_name}"

# COMMAND ----------

# MAGIC %md
# MAGIC # 3. DISPLAY INGESTION CONFIGURATION

# COMMAND ----------

# Human-readable summary of the resolved ingestion configuration
print(f"Catalog: {catalog}")
print(f"Source: {source_name}")
print(f"File Format: {file_format}")
print(f"Source Path: {source_path}")
print(f"Checkpoint Path: {checkpoint_path}")
print(f"Schema Path: {schema_path}")
print(f"Target Path: {target_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC # 4. AUTO LOADER STREAMING INGESTION

# COMMAND ----------

# ==================================================
# AUTO LOADER STREAMING INGESTION
#   - schema is tracked in schema_path (schema evolution)
#   - unexpected/mismatched columns are rescued into
#     _rescued_data (the silver quality rules expect this)
# ==================================================
reader = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", file_format)
    .option("cloudFiles.schemaLocation", schema_path)
    .option("cloudFiles.schemaEvolutionMode", "rescue")
    .option("rescuedDataColumn", "_rescued_data")
)

# CSV sources carry a header row
if file_format == "csv":
    reader = reader.option("header", "true")

source_df = reader.load(source_path)

# COMMAND ----------

# MAGIC %md
# MAGIC # 5. ADD INGESTION METADATA

# COMMAND ----------

# ==================================================
# INGESTION METADATA
# Attach audit columns used by the silver layer:
#   _ingestion_timestamp     : when the row was ingested
#   _source_file             : source file name
#   _source_file_path        : full source file path
#   _source_file_modified_at : source file modification time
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

# COMMAND ----------

# MAGIC %md
# MAGIC # 6. WRITE INTO BRONZE DELTA TABLE

# COMMAND ----------

# ==================================================
# WRITE INTO THE BRONZE DELTA TABLE
#   - append mode + AvailableNow trigger: processes only the
#     files landed since the last run, then stops
#   - checkpointLocation makes the next run incremental
#   - awaitTermination() blocks until the batch has finished,
#     so the completion message below is only printed when
#     the data is actually written
# ==================================================
bronze_ingestion_query = (
    bronze_df.writeStream
    .format("delta")
    .outputMode("append")
    .trigger(availableNow=True)
    .option("checkpointLocation", checkpoint_path)
    .option("path", target_path)
    .start()
)

bronze_ingestion_query.awaitTermination()


# COMMAND ----------

# MAGIC %md
# MAGIC # 7. INGESTION COMPLETION

# COMMAND ----------

# Reached only after the streaming query finished (awaitTermination above)
print(f"Ingestion completed successfully: {target_path}")

# COMMAND ----------

