# Data dictionary

| Entity | Column | Meaning |
|---|---|---|
| Hosts | host_id | Business key |
| Hosts | host_name, host_since | Profile name and start date |
| Hosts | is_superhost, response_rate | Boolean flag and percentage (0–100) |
| Listings | listing_id, host_id | Business key and host reference |
| Listings | property_type, room_type, city, country | Property descriptors |
| Listings | accommodates, bedrooms, bathrooms | Capacity and room counts; Snowflake retains original spelling `accomodates` |
| Listings | price_per_night | Nightly listing price |
| Bookings | booking_id, listing_id | Business key and listing reference |
| Bookings | booking_date, nights_booked | Booking date and length of stay |
| Bookings | booking_amount | Original amount; source definition ambiguous |
| Bookings | cleaning_fee, service_fee | Fee measures |
| Bookings | booking_status | confirmed or cancelled in supplied sample |
| All | created_at | Assumed source version timestamp |
| Silver | total_amount | Original nights_booked × booking_amount; verify semantics |
| Silver | tag, response_rate_quality | Derived price and response categories |
| Snapshots | dbt_scd_id, dbt_valid_from, dbt_valid_to | Version key and validity interval |
| Fact | listing_sk, host_sk | Historical snapshot keys |

No source currency or timezone contract was supplied; do not infer one for business reporting.
