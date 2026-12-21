# ==================================================
# SILVER TRANSFORMATIONS — PASSENGERS
# Flight Analytics lakehouse — silver SDP pipeline
#
# Entity file for the PASSENGERS source. Declares the
# passenger-specific metadata (business columns,
# transformations, quality rules) and calls
# register_entity() from utilities/silver_common.py,
# which builds the full silver flow:
#
#   bronze → _validated_passengers (private) →
#   silver.passengers + quarantine.passengers →
#   silver.passengers_cdc (AUTO CDC, SCD type 1 —
#   read by the gold dim_passengers dimension)
# ==================================================

from utilities.silver_common import register_entity

# ==================================================
# 1. BUSINESS COLUMNS
# The columns that make up a passenger record — read
# from Bronze and carried through to the silver and
# CDC tables. Also the expected landing CSV schema:
# anything extra is rescued into _rescued_data and
# rejected by the standard no_rescued_data rule.
# passenger_id is the primary key of the CDC flow.
# ==================================================

BUSINESS_COLUMNS = [
    "passenger_id",
    "name",
    "gender",
    "nationality"
]

# ==================================================
# 2. TRANSFORMATIONS
# {column: SQL expression} applied while validating
# each record. Entity-specific: gender is normalized
# to UPPER case for consistent values. _processed_at
# is stamped on every record and drives the CDC
# sequencing (newest record wins in
# silver.passengers_cdc).
# ==================================================

TRANSFORMATIONS = {
    "gender": "UPPER(gender)",
    "_processed_at": "current_timestamp()"
}

# ==================================================
# 3. DATA QUALITY RULES
# {rule_name: SQL boolean condition}. Records failing
# any rule are classified REJECTED and quarantined
# (quarantine.passengers) together with the failure
# reasons. register_entity() adds the standard
# no_rescued_data rule automatically.
# ==================================================

QUALITY_RULES = {
    "valid_passenger_id": "passenger_id IS NOT NULL",
    "valid_passenger_name": "name IS NOT NULL"
}

# ==================================================
# 4. REGISTER SILVER PIPELINE
# Builds the complete silver flow for passengers via
# register_entity() (see utilities/silver_common.py,
# section 8). scd_type=1 keeps only the latest record
# per passenger_id in silver.passengers_cdc.
# ==================================================

register_entity(
    spark=spark,
    entity="passengers",
    primary_key="passenger_id",
    business_columns=BUSINESS_COLUMNS,
    transformations=TRANSFORMATIONS,
    quality_rules=QUALITY_RULES,
    scd_type=1
)