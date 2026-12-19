# Code flow

1. `scripts/generate_data.py` creates files with the same header order as the sample; `validate_source_data.py` catches malformed records before upload.
2. `snowflake/01_setup.sql` creates source tables; `02_stage.sql` connects S3; `03_load.sql` copies immutable batches.
3. `models/sources/sources.yml` maps dbt source names to staging relations. `bronze_*.sql` deduplicates versions and MERGEs new/current rows.
4. `silver_*.sql` uses `ref()` to depend on Bronze, computes booking totals via `multiply`, host response quality and price tags via `tag`.
5. `snapshots/dim_*.yml` tracks Silver changes using source created_at as the version timestamp. The original ephemeral model names remain as projections of Silver; they are not needed by snapshots.
6. `models/gold/obt.sql` uses the original Jinja configuration pattern, now with `ref()` dependencies. `fact.sql` joins historical snapshots with a half-open interval.
7. `models/schema.yml` and `tests/*.sql` enforce quality. `generate_schema_name` preserves original layer names.
