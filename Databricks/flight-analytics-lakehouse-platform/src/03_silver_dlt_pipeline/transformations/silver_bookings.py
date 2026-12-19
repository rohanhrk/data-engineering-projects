from silver_common import register_entity

BUSINESS_COLUMNS = [
    "booking_id",
    "passenger_id",
    "flight_id",
    "airport_id",
    "amount",
    "booking_date"
]

TRANSFORMATIONS = {
    "amount": "TRY_CAST(amount AS DECIMAL(18, 2))",
    "booking_date": "TRY_CAST(booking_date AS DATE)"
}

QUALITY_RULES = {
    "valid_booking_id": "booking_id IS NOT NULL",
    "valid_passenger_id": "passenger_id IS NOT NULL",
    "valid_flight_id": "flight_id IS NOT NULL",
    "valid_airport_id": "airport_id IS NOT NULL",
    "valid_amount": "amount IS NOT NULL AND amount >= 0",
    "valid_booking_date": "booking_date IS NOT NULL"
}

register_entity(
    spark=spark,
    entity="bookings",
    primary_key="booking_id",
    business_columns=BUSINESS_COLUMNS,
    transformations=TRANSFORMATIONS,
    quality_rules=QUALITY_RULES
)