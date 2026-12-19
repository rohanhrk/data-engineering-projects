from silver_common import register_entity

BUSINESS_COLUMNS = [
    "airport_id",
    "airport_name",
    "city",
    "country"
]

TRANSFORMATIONS = {}

QUALITY_RULES = {
    "valid_airport_id": "airport_id IS NOT NULL",
    "valid_airport_name": "airport_name IS NOT NULL"
}

register_entity(
    spark=spark,
    entity="airports",
    primary_key="airport_id",
    business_columns=BUSINESS_COLUMNS,
    transformations=TRANSFORMATIONS,
    quality_rules=QUALITY_RULES
)