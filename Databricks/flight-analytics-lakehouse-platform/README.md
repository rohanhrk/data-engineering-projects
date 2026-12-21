# Flight Analytics Lakehouse Platform

A Databricks project that turns four CSV feeds into a booking-level dataset for airline, route and airport analysis. It preserves incoming records, separates invalid rows for investigation and applies corrections to the current booking record.

**Stack** · Databricks · Unity Catalog · Python · PySpark · SQL · Delta Lake · Auto Loader · Lakeflow Spark Declarative Pipelines

[Business problem](#business-problem) · [Architecture](#architecture) · [Data model](#data-model) · [Run the project](#run-the-project) · [Validate a run](#validate-a-run) · [Engineering challenges](#engineering-challenges)

## Business problem

A booking file contains an amount and several IDs. To compare routes, an analyst needs the airline, origin and destination from the flight feed. To analyse passengers or airports, the analyst needs two more feeds. Files arrive independently, and a corrected booking can appear after its original record. Summing every incoming row can therefore count the same booking twice.

The platform produces a current view of bookings while keeping the accepted and rejected source records available for investigation. It supports questions such as:

- Which routes have the most bookings and the highest total booked amount?
- How does average booking value vary by airline and booking month?
- Which bookings still lack a matching flight, passenger or airport?
- How many incoming records failed validation, and which source files need attention?

**Metric definitions.** Count bookings at one row per `booking_id`. Use `booking_date` for sales trends and `flight_date` for travel trends. The supplied fields contain no currency, refund or settlement status. Aggregate amounts only when a common currency is established. Treat the result as booked value, not net revenue.

## Architecture

![CSV feeds flow through Bronze, Silver and Gold to SQL analysis](docs/images/01-architecture.png)

<details>
<summary>View the detailed Mermaid diagram</summary>

```mermaid
flowchart TD
    R["Raw CSV files<br/>flights · airports · passengers · bookings"] --> A["Auto Loader<br/>one run per source"]
    S[("Per-source checkpoints<br/>and inferred schemas")] <--> A
    A --> B[("Bronze Delta history")]
    B --> V["Silver private validation<br/>standardize · cast · check rules"]
    V -->|Rejected| Q[("Quarantine")]
    V -->|Accepted| E[("Silver event history")]
    E --> C["AUTO CDC · SCD Type 1<br/>latest accepted row per business key"]
    C -->|Airports, flights, passengers| D["Build dimensions"]
    C -->|Bookings| F["Build booking facts"]
    D -->|Surrogate key lookups| F
    F --> G[("Gold booking fact")]
    G --> SQL["SQL analysis"]
```

</details>

**Bronze** uses Auto Loader to pick up new files. Each source has its own checkpoint and schema state. File metadata and ingestion timestamps support tracing a record back to its input.

**Silver** uses one transformation file per entity. Each calls `register_entity()` in `utilities/silver_common.py`. A private validation step routes accepted and rejected rows into separate outputs. Only accepted events feed AUTO CDC.

| Output | What one row represents |
| --- | --- |
| `silver.<entity>` | One accepted event, including later corrections |
| `quarantine.<entity>` | One rejected event for investigation |
| `silver.<entity>_cdc` | The latest accepted state of one business key |

AUTO CDC sequences changes by `_processed_at` and source-file metadata. A late-arriving old record can supersede a more recent business change. The inputs do not supply an authoritative source change sequence.

**Gold** uses two reusable notebooks. `build_dimensions` reads dimension definitions, selects the latest record per key, assigns surrogate keys to new members and merges changes. `build_facts` reads booking changes, uses left joins to look up dimension keys and merges on the configured fact keys. It updates a match only when the incoming CDC value is newer.

## Data model

### Source contracts

| CSV feed | Business key | Other business fields |
| --- | --- | --- |
| `flights` | `flight_id` | `airline`, `origin`, `destination`, `flight_date` |
| `airports` | `airport_id` | `airport_name`, `city`, `country` |
| `passengers` | `passenger_id` | `name`, `gender`, `nationality` |
| `bookings` | `booking_id` | `passenger_id`, `flight_id`, `airport_id`, `amount`, `booking_date` |

Bronze also captures `_rescued_data`, `_ingestion_timestamp`, `_source_file`, `_source_file_path` and `_source_file_modified_at`. Keep identifiers as strings to preserve leading zeros. Validate dates and amounts before aggregation.

### Gold star schema

![Booking fact with passenger, flight and airport dimensions](docs/images/04-gold-star-schema.png)

The intended fact grain is **one row per booking**. The diagram shows logical relationships. The amount precision is illustrative. Match each dimension to its same-named surrogate key in the fact table. Check `dim_config.json` and `fact_config.json` for physical key names and selected columns. A booking can temporarily have no matching dimension row.

<details>
<summary>View the detailed Mermaid diagram</summary>

```mermaid
erDiagram
    DIM_PASSENGERS |o--o{ FACT_BOOKINGS : identifies
    DIM_FLIGHTS |o--o{ FACT_BOOKINGS : describes
    DIM_AIRPORTS |o--o{ FACT_BOOKINGS : references
    DIM_PASSENGERS {
        bigint passenger_sk PK
        string passenger_id
        string name
        string gender
        string nationality
    }
    DIM_FLIGHTS {
        bigint flight_sk PK
        string flight_id
        string airline
        string origin
        string destination
        date flight_date
    }
    DIM_AIRPORTS {
        bigint airport_sk PK
        string airport_id
        string airport_name
        string city
        string country
    }
    FACT_BOOKINGS {
        string booking_id PK
        bigint passenger_sk FK
        bigint flight_sk FK
        bigint airport_sk FK
        date booking_date
        decimal amount
    }
```

</details>

The airport relationship uses the booking's `airport_id`. The flight's `origin` and `destination` describe the route. The input contract does not establish that the booking airport is the departure airport.

### How a correction moves through the model

Suppose booking `B101` arrives with amount 4,500. A later file corrects it to 4,800. If both records pass validation and the correction has a newer sequence, Silver retains both accepted events. The CDC table holds one current booking. After the Gold merge, `B101` contributes **4,800** to booked value. This is an illustrative example.

## Repository guide

| Path | Responsibility |
| --- | --- |
| `00_setup/create_catalog_objects` | Create the catalog, schemas and volumes |
| `01_config/ingestion_config.py` | Define source names, ingestion settings and paths |
| `01_config/dim_config.json` | Define dimension inputs, business keys, CDC columns and outputs |
| `01_config/fact_config.json` | Define fact inputs, dimension lookups, merge keys and outputs |
| `02_bronze/incremental_ingestion` | Ingest a source selected with the `source_name` widget |
| `03_silver_dlt_pipeline/transformations/silver_<entity>.py` | Register entity-specific columns, transformations and quality rules |
| `03_silver_dlt_pipeline/utilities/silver_common.py` | Share validation, routing and AUTO CDC logic |
| `04_gold/build_dimensions` | Build or update configured dimensions |
| `04_gold/build_facts` | Resolve dimension keys and build or update facts |

Databricks Git folders may display notebooks with `.py` or `.ipynb` extensions.

## Run the project

### 1. Prepare the workspace

- Connect the repository through a Databricks Git folder. Keep the folder structure intact so relative imports and configuration paths resolve.
- Use a Unity Catalog-enabled workspace with notebook compute and serverless Lakeflow pipeline access.
- Run setup with an identity allowed to create the required catalog objects. The runtime identity needs access to the code, source volumes, checkpoint locations and target schemas.
- Prepare CSV files for all four entities using the fields above. Use synthetic passenger data for public demonstrations.

### 2. Create and verify the storage layout

Run `00_setup/create_catalog_objects` once. The default catalog is `flight_analytics_dev`. Verify it in the SQL editor.

```sql
SHOW SCHEMAS IN flight_analytics_dev;

SHOW VOLUMES IN flight_analytics_dev.raw;

SHOW VOLUMES IN flight_analytics_dev.bronze;
```

Expected schemas include `raw`, `bronze`, `silver`, `quarantine`, `gold`, `serving` and `monitoring`. The documented build ends at Gold.

| Volume | Contents |
| --- | --- |
| `raw.raw_file_volume` | Incoming CSV files grouped by entity |
| `bronze.raw_data` | Bronze Delta datasets stored by path |
| `bronze.pipeline_state` | Auto Loader checkpoints and inferred schemas |

### 3. Upload files and run Bronze

![Auto Loader uses separate checkpoints for the four sources](docs/images/02-bronze-ingestion.png)

Place each CSV in the corresponding folder. The filenames below are examples.

```text
/Volumes/flight_analytics_dev/raw/raw_file_volume/
├── airports/airports_001.csv
├── flights/flights_001.csv
├── passengers/passengers_001.csv
└── bookings/bookings_001.csv
```

The source_name widget selects the source defined in the configuration. Check the paths in `01_config/ingestion_config.py`. Run `02_bronze/incremental_ingestion` once for each `source_name` value — `airports`, `flights`, `passengers`, `bookings`. For subsequent deliveries, use new filenames and retain the existing checkpoints.

### 4. Configure and run Silver

![Silver validation routes rejected events to quarantine and accepted history to AUTO CDC](docs/images/03-silver-quality-cdc.png)

Create or open the Lakeflow ETL pipeline. Set the destination before the first update. If another pipeline already owns these tables, inspect its settings before starting a replacement.

| Setting | Value |
| --- | --- |
| Name | `03_silver_dlt_pipeline` |
| Mode and compute | Triggered, serverless |
| Root folder | Repository's `03_silver_dlt_pipeline/` directory |
| Source code | `transformations/` under the root |
| Default catalog | `flight_analytics_dev` |
| Default schema | `silver` |

Keep `utilities/` under the root for imports. Check the Bronze path and quarantine destination in `silver_common.py`. Run a dry run to validate definitions, then start a normal update. Wait for success before running Gold.

```sql
SHOW TABLES IN flight_analytics_dev.silver;

SHOW TABLES IN flight_analytics_dev.quarantine;
```

Expect an accepted-event table, a current-state table and a quarantine table for each configured entity.

### 5. Build Gold in dependency order

1. Check both JSON configuration files against the published Silver tables.
2. Run `04_gold/build_dimensions` or the `gold_dimension_builder` job.
3. After all required dimensions succeed, run `04_gold/build_facts`.
4. Confirm the outputs with `SHOW TABLES IN flight_analytics_dev.gold;`.

| Widget | Normal run | Targeted run |
| --- | --- | --- |
| `entities` | Empty selects all configured entities | Comma-separated names from the relevant JSON file |
| `backfill_refresh` | Empty uses the target watermark | Timestamp override for historical reprocessing |

For the first run, leave both widgets empty. The dimension builder uses a 1900 baseline when no target watermark exists. For a backfill, confirm the notebook's timestamp format and rebuild behaviour first. Reprocessing a range does not by itself guarantee that an equal-version fact will be updated.

### 6. Schedule repeat runs

A suggested Lakeflow Jobs dependency graph is shown below. Configure downstream tasks to run only after all required upstream tasks succeed.

```mermaid
flowchart LR
    A["Bronze · airports"] --> S["Silver pipeline"]
    B["Bronze · flights"] --> S
    C["Bronze · passengers"] --> S
    D["Bronze · bookings"] --> S
    S --> E["build_dimensions"]
    E --> F["build_facts"]
    F --> G["Validation queries"]
```

Keep the one-time setup outside the recurring workflow. If you parallelize Gold processing, give each concurrent task a distinct target and wait for every required dimension before starting facts.

## Validate a run

Run the following checks in the Databricks SQL editor after a completed update. Use the configured physical names if they differ from the examples.

### Check current booking keys and amounts

The first two queries should return zero rows. The third surfaces missing values and permits comparison with the previous run.

```sql
SELECT booking_id, COUNT(*) AS row_count
FROM flight_analytics_dev.silver.bookings_cdc
GROUP BY booking_id
HAVING booking_id IS NULL OR COUNT(*) > 1;

SELECT booking_id, COUNT(*) AS row_count
FROM flight_analytics_dev.gold.fact_bookings
GROUP BY booking_id
HAVING booking_id IS NULL OR COUNT(*) > 1;

SELECT
    COUNT(*) AS bookings,
    COUNT(*) - COUNT(amount) AS missing_amounts,
    SUM(amount) AS booked_value
FROM flight_analytics_dev.gold.fact_bookings;
```

### Reconcile input events

For each entity, compare counts over the same processing window. The example assumes the Bronze path ends in `/bookings`. Check the configured folder before running it.

```sql
WITH counts AS (
    SELECT
        (SELECT COUNT(*) FROM delta.`/Volumes/flight_analytics_dev/bronze/raw_data/bookings`) AS bronze_rows,
        (SELECT COUNT(*) FROM flight_analytics_dev.silver.bookings) AS accepted_rows,
        (SELECT COUNT(*) FROM flight_analytics_dev.quarantine.bookings) AS rejected_rows
)
SELECT
    *,
    bronze_rows - accepted_rows - rejected_rows AS unexplained_rows
FROM counts;
```

Expect zero unexplained rows when every Bronze event is routed exactly once and the three datasets cover the same history. Use accepted event history here because the CDC table collapses multiple versions of a booking.

### Check unmatched dimension keys

```sql
SELECT
    COUNT(*) AS bookings,
    COUNT(*) - COUNT(passenger_sk) AS missing_passenger_keys,
    COUNT(*) - COUNT(flight_sk) AS missing_flight_keys,
    COUNT(*) - COUNT(airport_sk) AS missing_airport_keys
FROM flight_analytics_dev.gold.fact_bookings;
```

Investigate missing keys before publishing reports. If the builder assigns an unknown-member key, also check that configured value.

### Test an incremental rerun

| Test | Expected observation |
| --- | --- |
| Run again with no new files | Booking count and booked value stay stable |
| Add a valid booking in a new file | The new ID appears once in the current-state and fact tables |
| Correct an existing booking with a newer sequence | Accepted history grows, the fact amount changes and the booking count stays stable |
| Add a row that violates a configured rejection rule | The row appears in quarantine and cannot replace an accepted current record |

## Business analysis

This example ranks routes by monthly booked value. The left join keeps bookings with missing flight lookups visible. Confirm that the key names match your Gold configuration before running it.

```sql
SELECT
    DATE_TRUNC('MONTH', b.booking_date) AS booking_month,
    COALESCE(f.airline, 'Unmatched') AS airline,
    f.origin,
    f.destination,
    COUNT(*) AS bookings,
    SUM(b.amount) AS booked_value,
    ROUND(AVG(b.amount), 2) AS average_booking_value
FROM flight_analytics_dev.gold.fact_bookings AS b
LEFT JOIN flight_analytics_dev.gold.dim_flights AS f
    ON b.flight_sk = f.flight_sk
GROUP BY 1, 2, 3, 4
ORDER BY booking_month DESC, booked_value DESC;
```

## Engineering challenges

| Challenge | Design response and operational check |
| --- | --- |
| Catalog change caused a cross-catalog permission error | Set the catalog and schema before the initial update. Inspect existing table ownership and pipeline IDs before migration. Preserve existing data and checkpoints during diagnosis. |
| File retries and repeated business IDs | Auto Loader checkpoints track file ingestion. AUTO CDC resolves accepted versions of a business key. Test both file retries and corrections delivered in a new file. |
| Invalid dates, amounts or missing IDs | Centralize validation and route rejected events to quarantine. Trace the source file, correct the input and deliver a new file. |
| Late or out-of-order changes | Processing time orders arrivals. A source version or source update timestamp would improve business-time ordering. |
| Rows arrive at or below the Gold watermark | A strict greater-than filter can miss late rows or ties. Compare affected keys against Silver and plan a bounded replay with merge checks. |
| A dimension arrives after its booking | A left join preserves the booking, but a missing key can remain after the dimension loads. An equal-version fact may fail the newer-only merge condition. Identify affected IDs and repair the lookup explicitly. |
| Surrogate keys across incremental runs | Preserve existing business-key mappings. Verify that newly assigned keys are unique across batches and avoid concurrent writers to the same dimension. |

## Author

Rohan Hazarika · rohanhrk1999@gmail.com
