# Databricks notebook source
# DBTITLE 1,Create Catalog Objects (Workspace Setup)
# MAGIC %md
# MAGIC # Create Catalog Objects (Workspace Setup)
# MAGIC
# MAGIC One-time bootstrap for the Flight Analytics lakehouse: creates the Unity Catalog catalog, its schemas (raw, bronze, silver, gold, serving, quarantine, monitoring), the raw and bronze volumes, and the per-entity landing folders used by the ingestion layers. Every statement is idempotent, so the notebook can be safely re-run at any time.

# COMMAND ----------

# DBTITLE 1,Configuration header
# MAGIC %md
# MAGIC # **0. CONFIGURATION (CATALOG, SCHEMAS, VOLUMES)**

# COMMAND ----------


# ==================================================
# CONFIGURATION
#   catalog        : Unity Catalog catalog (widget / job parameter)
#   schemas        : schemas to create inside the catalog
#   raw_volumes    : volumes under the raw schema
#   raw_folders    : per-entity landing folders in the raw volume
#   bronze_volumes : volumes for the bronze layer
#   bronze_folders : per-entity folders in the bronze volume
# ==================================================

# Catalog name (set via widget / job parameter)
dbutils.widgets.text("catalog", "flight_analytics_dev", "Unity Catalog catalog")

# Selected catalog name
catalog = dbutils.widgets.get("catalog")

# Schemas for the medallion architecture + supporting layers
schemas = ["raw", "bronze", "silver", "gold", "serving", "quarantine", "monitoring"]

# Raw layer: landing volume + per-entity source folders
raw_volumes = ["raw_file_volume"]
raw_folders = ["flights", "airports", "passengers", "bookings"]

# Bronze layer: volumes + per-entity folders
bronze_volumes = ["raw_data", "pipeline_state"]
bronze_folders = ["flights", "airports", "passengers", "bookings"]

# COMMAND ----------

# DBTITLE 1,Create objects header
# MAGIC %md
# MAGIC # **1. CREATE CATALOG, SCHEMAS AND VOLUMES**

# COMMAND ----------

# Every statement below is idempotent (IF NOT EXISTS), so the
# notebook can be safely re-run at any time

# 1. Catalog (skipped gracefully if the workspace does not allow creation)
try:
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog}")
except Exception as exc:
    print(f"Catalog creation skipped for {catalog}: {exc}")

# 2. Schemas
spark.sql(f"USE CATALOG {catalog}")

for schema_name in schemas:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema_name}")

# 3. Raw layer volumes + per-entity landing folders
for volume_name in raw_volumes:
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.raw.{volume_name}")

base_path = f"/Volumes/{catalog}/raw/raw_file_volume"
for folder in raw_folders:
    dbutils.fs.mkdirs(f"{base_path}/{folder}")

# 4. Bronze layer volumes + per-entity folders
for volume_name in bronze_volumes:
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.bronze.{volume_name}")

base_path = f"/Volumes/{catalog}/bronze/raw_data"
for folder in bronze_folders:
    dbutils.fs.mkdirs(f"{base_path}/{folder}")




# COMMAND ----------

# DBTITLE 1,Setup validation header
# MAGIC %md
# MAGIC # **2. SETUP VALIDATION**

# COMMAND ----------

# Confirmation: report the catalog as ready with the setup timestamp
display(
    spark.sql(
        f"""
            SELECT 
                'catalog_ready' AS setup_status, 
                '{catalog}' AS catalog_name, 
                current_timestamp() AS checked_at
        """
    )
)