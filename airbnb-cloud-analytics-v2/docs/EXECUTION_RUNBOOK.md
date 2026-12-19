# Execution runbook

Follow the root README for provisioning, loading and dbt commands. Use immutable batch paths and never replace a loaded file. Run source tests before build. On errors inspect COPY history and dbt failures; correct the source with a newer version where possible. A conflicting timestamp requires removal/correction of the bad staging rows in a controlled dev repair, not a forced replay.

From root, generate a fresh alternative full batch (use a new database rather than mixing with sample IDs):

```powershell
uv run python scripts/generate_data.py --scenario full --output data/generated/full --hosts 200 --listings 500 --bookings 5000
uv run python scripts/validate_source_data.py data/generated/full
```

After loading the original sample, build it before loading each subsequent batch:

```powershell
uv run python scripts/generate_data.py --scenario incremental --output data/generated/delta --seed 43
uv run python scripts/validate_source_data.py data/generated/delta --delta
aws s3 cp data/generated/delta/ s3://YOUR_BUCKET/raw/batch_002/ --recursive
```

Change all three stage paths in a copy of `03_load.sql` to batch_002; execute COPY, preflight tests, then dbt build. Expect one additional booking and updated host/listing/booking versions. Re-run build without loading: no additional snapshot versions or current keys should appear. Generate `duplicates` (exact repeats, expect no changes), then `late` (seed 44; timestamp between initial and delta, expect new booking captured despite being older than global max). Use `--base` to point to a full alternative dataset. Each output directory must be new. For repeated incremental experiments use a suitably updated base dataset and distinct seeds; the generator is not a stateful simulator.

Generate `invalid` or `conflict` only in a disposable database. Invalid rows should fail offline checks and dbt quality checks; conflict rows should fail source preflight. Do not continue build with known conflicts. Delete disposable data or restore clean sample after tests.

No live deployment or scheduler is supplied. Existing environments need a migration plan: recreate transformed relations in a new dev database, replay available history as separate batches in time order, and compare with existing results. Never destroy historical snapshots to upgrade in place.
