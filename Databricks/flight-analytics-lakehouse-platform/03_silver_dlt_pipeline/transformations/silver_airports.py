# ==================================================
# SILVER TRANSFORMATIONS — AIRPORTS
# Flight Analytics lakehouse — silver SDP pipeline
#
# Entity file for the AIRPORTS source. Declares the
# airport-specific metadata (business columns,
# transformations, quality rules) and calls
# register_entity() from utilities/silver_common.py,
# which builds the full silver flow:
#
#   bronze → _validated_airports (private) →
#   silver.airports + quarantine.airports →
#   silver.airports_cdc (AUTO CDC, SCD type 1 —
#   read by the gold dim_airports dimension)
# ==================================================

from utilities.silver_common import register_entity

# ==================================================
# 1. BUSINESS COLUMNS
# The columns that make up an airport record — read
# from Bronze and carried through to the silver and
# CDC tables. Also the expected landing CSV schema:
# anything extra is rescued into _rescued_data and
# rejected by the standard no_rescued_data rule.
# ==================================================

BUSINESS_COLUMNS = [
    "airport_id",
    "airport_name",
    "city",
    "country"
]

# ==================================================
# 2. TRANSFORMATIONS
# {column: SQL expression} applied while validating
# each record. No airport-specific conversions are
# needed — strings are trimmed and cleansed by
# clean_strings() in silver_common. _processed_at is
# stamped on every record and drives the CDC
# sequencing (newest record wins in silver.airports_cdc).
# ==================================================

TRANSFORMATIONS = {
    "_processed_at": "current_timestamp()"
}

# ==================================================
# 3. DATA QUALITY RULES
# {rule_name: SQL boolean condition}. Records failing
# any rule are classified REJECTED and quarantined
# (quarantine.airports) together with the failure
# reasons. register_entity() adds the standard
# no_rescued_data rule automatically.
# ==================================================

QUALITY_RULES = {
    "valid_airport_id": "airport_id IS NOT NULL",
    "valid_airport_name": "airport_name IS NOT NULL"
}

# ==================================================
# 4. REGISTER SILVER PIPELINE
# Builds the complete silver flow for airports via
# register_entity() (see utilities/silver_common.py,
# section 8). scd_type=1 keeps only the latest record
# per airport_id in silver.airports_cdc.
# ==================================================

register_entity(
    spark=spark,
    entity="airports",
    primary_key="airport_id",
    business_columns=BUSINESS_COLUMNS,
    transformations=TRANSFORMATIONS,
    quality_rules=QUALITY_RULES,
    scd_type=1
)