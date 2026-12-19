from silver_common import register_entity

BUSINESS_COLUMNS = [
    "passenger_id",
    "name",
    "gender",
    "nationality"
]

TRANSFORMATIONS = {
    "gender": "UPPER(gender)"
}

QUALITY_RULES = {
    "valid_passenger_id": "passenger_id IS NOT NULL",
    "valid_passenger_name": "name IS NOT NULL"
}

register_entity(
    spark=spark,
    entity="passengers",
    primary_key="passenger_id",
    business_columns=BUSINESS_COLUMNS,
    transformations=TRANSFORMATIONS,
    quality_rules=QUALITY_RULES
)