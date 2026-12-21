# ==================================================
# SILVER TRANSFORMATIONS — BOOKINGS
# Flight Analytics lakehouse — silver SDP pipeline
#
# Entity file for the BOOKINGS source. Declares the
# booking-specific metadata (business columns,
# transformations, quality rules) and calls
# register_entity() from utilities/silver_common.py,
# which builds the full silver flow:
#
#   bronze → _validated_bookings (private) →
#   silver.bookings + quarantine.bookings →
#   silver.bookings_cdc (AUTO CDC, SCD type 1 —
#   read by the gold dim_bookings dimension)
# ==================================================

from utilities.silver_common import register_entity

# ==================================================
# 1. BUSINESS COLUMNS
# The columns that make up a booking record — read
# from Bronze and carried through to the silver and
# CDC tables. Also the expected landing CSV schema:
# anything extra is rescued into _rescued_data and
# rejected by the standard no_rescued_data rule.
# booking_id is the primary key of the CDC flow.
# ==================================================

BUSINESS_COLUMNS = [
    "booking_id",
    "passenger_id",
    "flight_id",
    "airport_id",
    "amount",
    "booking_date"
]

# ==================================================
# 2. TRANSFORMATIONS
# {column: SQL expression} applied while validating
# each record. Entity-specific: amount and booking_date
# are TRY_CAST to their proper types (bad values become
# NULL instead of failing the run, and are then
# rejected by the rules below). _processed_at is
# stamped on every record and drives the CDC
# sequencing (newest record wins in silver.bookings_cdc).
# ==================================================

TRANSFORMATIONS = {
    "amount": "TRY_CAST(amount AS DECIMAL(18, 2))",
    "booking_date": "TRY_CAST(booking_date AS DATE)",
    "_processed_at": "current_timestamp()"
}

# ==================================================
# 3. DATA QUALITY RULES
# {rule_name: SQL boolean condition}. Records failing
# any rule are classified REJECTED and quarantined
# (quarantine.bookings) together with the failure
# reasons — including amounts that fail to cast or
# are negative. register_entity() adds the standard
# no_rescued_data rule automatically.
# ==================================================

QUALITY_RULES = {
    "valid_booking_id": "booking_id IS NOT NULL",
    "valid_passenger_id": "passenger_id IS NOT NULL",
    "valid_flight_id": "flight_id IS NOT NULL",
    "valid_airport_id": "airport_id IS NOT NULL",
    "valid_amount": "amount IS NOT NULL AND amount >= 0",
    "valid_booking_date": "booking_date IS NOT NULL"
}

# ==================================================
# 4. REGISTER SILVER PIPELINE
# Builds the complete silver flow for bookings via
# register_entity() (see utilities/silver_common.py,
# section 8). scd_type=1 keeps only the latest record
# per booking_id in silver.bookings_cdc.
# ==================================================

register_entity(
    spark=spark,
    entity="bookings",
    primary_key="booking_id",
    business_columns=BUSINESS_COLUMNS,
    transformations=TRANSFORMATIONS,
    quality_rules=QUALITY_RULES,
    scd_type=1
)