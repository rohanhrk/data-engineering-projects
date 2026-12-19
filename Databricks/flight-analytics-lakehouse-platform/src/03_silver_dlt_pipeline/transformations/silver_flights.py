from silver_common import register_entity

BUSINESS_COLUMNS = [
    "flight_id",
    "airline",
    "origin",
    "destination",
    "flight_date"
]

TRANSFORMATIONS = {
    "flight_date": "TRY_CAST(flight_date AS DATE)"
}

QUALITY_RULES = {
    "valid_flight_id": "flight_id IS NOT NULL",
    "valid_airline": "airline IS NOT NULL",
    "valid_origin": "origin IS NOT NULL",
    "valid_destination": "destination IS NOT NULL",
    "valid_flight_date": "flight_date IS NOT NULL"
}

register_entity(
    spark=spark,
    entity="flights",
    primary_key="flight_id",
    business_columns=BUSINESS_COLUMNS,
    transformations=TRANSFORMATIONS,
    quality_rules=QUALITY_RULES
)