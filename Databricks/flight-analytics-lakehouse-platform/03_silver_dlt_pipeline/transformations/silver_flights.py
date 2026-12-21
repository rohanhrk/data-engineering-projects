# ==================================================
# SILVER TRANSFORMATIONS — FLIGHTS
# Flight Analytics lakehouse — silver SDP pipeline
#
# Entity file for the FLIGHTS source. Declares the
# flight-specific metadata (business columns,
# transformations, quality rules) and calls
# register_entity() from utilities/silver_common.py,
# which builds the full silver flow:
#
#   bronze → _validated_flights (private) →
#   silver.flights + quarantine.flights →
#   silver.flights_cdc (AUTO CDC, SCD type 1 —
#   read by the gold dim_flights dimension)
# ==================================================

from utilities.silver_common import register_entity

# ==================================================
# 1. BUSINESS COLUMNS
# The columns that make up a flight record — read
# from Bronze and carried through to the silver and
# CDC tables. Also the expected landing CSV schema:
# anything extra is rescued into _rescued_data and
# rejected by the standard no_rescued_data rule.
# flight_id is the primary key of the CDC flow.
# ==================================================

BUSINESS_COLUMNS = [
    "flight_id",
    "airline",
    "origin",
    "destination",
    "flight_date"
]

# ==================================================
# 2. TRANSFORMATIONS
# {column: SQL expression} applied while validating
# each record. Entity-specific: flight_date is
# TRY_CAST to DATE (bad values become NULL instead
# of failing the run, and are then rejected by the
# rules below). _processed_at is stamped on every
# record and drives the CDC sequencing (newest record
# wins in silver.flights_cdc).
# ==================================================

TRANSFORMATIONS = {
    "flight_date": "TRY_CAST(flight_date AS DATE)",
    "_processed_at": "current_timestamp()"
}

# ==================================================
# 3. DATA QUALITY RULES
# {rule_name: SQL boolean condition}. Records failing
# any rule are classified REJECTED and quarantined
# (quarantine.flights) together with the failure
# reasons. register_entity() adds the standard
# no_rescued_data rule automatically.
# ==================================================

QUALITY_RULES = {
    "valid_flight_id": "flight_id IS NOT NULL",
    "valid_airline": "airline IS NOT NULL",
    "valid_origin": "origin IS NOT NULL",
    "valid_destination": "destination IS NOT NULL",
    "valid_flight_date": "flight_date IS NOT NULL"
}

# ==================================================
# 4. REGISTER SILVER PIPELINE
# Builds the complete silver flow for flights via
# register_entity() (see utilities/silver_common.py,
# section 8). scd_type=1 keeps only the latest record
# per flight_id in silver.flights_cdc.
# ==================================================

register_entity(
    spark=spark,
    entity="flights",
    primary_key="flight_id",
    business_columns=BUSINESS_COLUMNS,
    transformations=TRANSFORMATIONS,
    quality_rules=QUALITY_RULES,
    scd_type=1
)