# Airbnb Cloud Analytics Platform

**AWS S3 · Snowflake · dbt Core · Python | Portfolio project, version 2.0**

A batch ELT pipeline for bookings, hosts and listings. CSV files land in S3, Snowflake COPY INTO loads append-only staging tables, and dbt transforms data into Bronze, Silver and Gold schemas. Gold provides a booking-grain fact, a current-state one big table (OBT), and three SCD2 snapshots. No scheduler or orchestration service has been added.

![Architecture](docs/images/architecture.png)

## Dataset and model

The original sample contains 200 hosts, 500 listings and 5,000 bookings. Synthetic data generation supports repeatable experiments, not actual Airbnb customer data.

![Source data model](docs/images/source_er.png)

| Layer | Models | Grain and materialization |
|---|---|---|
| Staging | hosts, listings, bookings | Appended CSV versions |
| Bronze | bronze_hosts, bronze_listings, bronze_bookings | Latest per entity; incremental MERGE |
| Silver | silver_hosts, silver_listings, silver_bookings | Latest per entity; incremental MERGE, business attributes |
| Gold | dim_hosts, dim_listings, dim_bookings | Snapshot version per entity |
| Gold | obt | One booking, current attributes |
| Gold | fact | One booking, historical dimension keys |

![Gold data model](docs/images/gold_model.png)

## Repository

```text
.
├── README.md
├── pyproject.toml / uv.lock / .python-version
├── data/sample/                         # Original CSVs
├── scripts/                             # Generator and offline validation
├── snowflake/                           # Setup, stage, COPY SQL
├── airbnb_cloud_analytics_platform_project/
│   ├── dbt_project.yml / profiles.yml.example
│   ├── models/{sources,bronze,silver,gold}/
│   ├── macros/                          # Reusable SQL/Jinja
│   ├── snapshots/                       # Entity-grain SCD2
│   ├── tests/                           # Singular SQL quality checks
│   └── analyses/                        # Original learning examples
└── docs/                                # Diagrams and guides
```

## Quick start (Windows PowerShell)

1. Install Python 3.12, uv, AWS CLI and configure AWS credentials using a permitted profile. From the repository root run `uv sync --locked`. The original dependency lock is retained.
2. Validate sample CSVs: `uv run python scripts/validate_source_data.py data/sample`.
3. In Snowflake, execute `snowflake/01_setup.sql` with a provisioning role. Configure a storage integration named `AIRBNB_S3_INT` and AWS IAM trust for your bucket. Grant the runtime role usage on database, schemas, warehouse and integration/stage, SELECT on staging and creation/DML rights in transformation schemas. Edit the bucket in `02_stage.sql`, then execute it.
4. Upload original sample to an immutable batch prefix: `aws s3 cp data/sample/ s3://YOUR_BUCKET/raw/batch_001/ --recursive`. Run `snowflake/03_load.sql` in Snowflake. Do not FORCE duplicate loads.
5. Configure environment variables and dbt profile:

```powershell
$env:SNOWFLAKE_ACCOUNT = 'your-account'
$env:SNOWFLAKE_USER = 'your-user'
$env:SNOWFLAKE_ROLE = 'your-runtime-role'
$env:SNOWFLAKE_WAREHOUSE = 'your-warehouse'
$env:SNOWFLAKE_DATABASE = 'AIRBNB_DEV_DB'
$secret = Read-Host 'Snowflake password' -AsSecureString
$env:SNOWFLAKE_PASSWORD = [System.Net.NetworkCredential]::new('', $secret).Password
New-Item -ItemType Directory -Force "$HOME/.dbt"
if (!(Test-Path "$HOME/.dbt/profiles.yml")) {
    Copy-Item airbnb_cloud_analytics_platform_project/profiles.yml.example "$HOME/.dbt/profiles.yml"
} # Otherwise merge the example entry manually.
```

Use a fresh database/schema set for V2, not your existing snapshot tables. If changing the database, update the Snowflake SQL accordingly. The custom schema naming macro intentionally uses fixed layer names, so use a dedicated database per environment.

```powershell
cd airbnb_cloud_analytics_platform_project
uv run dbt debug
uv run dbt parse
uv run dbt test --select source:staging source_hosts_version_conflict source_listings_version_conflict source_bookings_version_conflict
uv run dbt build
uv run dbt docs generate
uv run dbt docs serve
```

The source preflight selector runs version-conflict and source not-null tests before transformation. See [execution guide](docs/EXECUTION_RUNBOOK.md) for delta experiments. Existing dbt profiles are not included. Do not overwrite a shared profiles file without merging the entry.

## Incremental and history behavior

![Incremental logic](docs/images/incremental_loading.png)

Bronze scans staging history, deduplicates by business key and timestamp, then merges only newer or previously unseen keys. This deliberately avoids global watermark loss at the expense of scanning the full source history. Same-key same-timestamp conflicting values are rejected in preflight; exact repeats are permitted. Silver merges current Bronze records (full input scan). Hard deletes and out-of-order historical version reconstruction are not implemented. A snapshot records changes observed between executions, not every intermediate change in a batch.

![SCD2](docs/images/scd_type_2.png)

Snapshots read directly from Silver instead of the denormalized OBT, avoiding duplicate entity keys. FACT resolves SCD2 keys at `booking_created_at`; missing history fails a quality test. Current-state descriptive measures in FACT come from OBT and are not historical attributes. The original `TOTAL_AMOUNT = NIGHTS_BOOKED * BOOKING_AMOUNT` formula is retained for compatibility; the original source does not establish whether booking_amount already represents a stay total. Verify this business definition before treating it as revenue. Synthetic generator treats it as a nightly rate for that formula.

## Quality and validation

- Source non-null keys and timestamps; conflicting source versions.
- Bronze/Silver uniqueness, referential integrity, status domain and business ranges.
- SCD2 nonoverlapping validity windows and exactly one open version per entity.
- Source-to-Silver key reconciliation, latest timestamp checks, FACT measure and key reconciliation, historical coverage, booking grain uniqueness.

Use `dbt build` after each batch. Negative tests intentionally fail; use an isolated dev database for them. See [quality guide](docs/DATA_QUALITY_GUIDE.md) and [design decisions](docs/DESIGN_DECISIONS.md).

## Verification status

Local CSV validation, synthetic batch generation, YAML/static reference checks and diagram rendering are performed offline. Snowflake execution and dbt runtime tests require your account and are not claimed as passed. See [validation report](docs/VALIDATION_REPORT.md).
