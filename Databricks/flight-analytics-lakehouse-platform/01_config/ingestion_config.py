# ==================================================
# INGESTION CONFIGURATION (SOURCE METADATA)
# Flight Analytics lakehouse — 01_config
#
# Defines the ingestion sources for the bronze layer.
# Each entry drives one run of the bronze
# incremental_ingestion notebook (02_bronze):
#   source_name : source entity — also the raw landing
#                 folder name (passengers, airports,
#                 flights, bookings)
#   file_format : landing file format for Auto Loader
#                 (csv, json, ...)
#
# The metadata is passed to the workflow as the task
# value "sources" (section 2) so downstream job tasks can
# run the ingestion once per source.
# ==================================================

# 1. Source metadata configuration

sources = [
    {
        "source_name": "passengers",
        "file_format": "csv"
    },
    {
        "source_name": "airports",
        "file_format": "csv"
    },
    {
        "source_name": "flights",
        "file_format": "csv"
    },
    {
        "source_name": "bookings",
        "file_format": "csv"
    }
]

# 2. Pass source metadata to the workflow
# (downstream tasks read it with dbutils.jobs.taskValues.get;
#  setting task values is only supported inside a job run)

dbutils.jobs.taskValues.set(
    key="sources",
    value=sources
)

# 3. Display source metadata (quick visual check of the configuration)

display(sources)