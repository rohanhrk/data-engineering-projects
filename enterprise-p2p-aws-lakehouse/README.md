# Enterprise P2P AWS Lakehouse — Phase 2

This repository implements the **approved source-database phase**: a realistic synthetic
Procure-to-Pay system, reproducible historical data, controlled incremental changes, and
validation against real PostgreSQL. It does not provision AWS or claim that DMS capture,
Iceberg processing, or the AI assistant has been implemented.

## Validation status

**Phase 2 passed:** 43 Python tests with zero skips, 21 SQL negative cases, a fully reconciled
86,872-row PostgreSQL baseline, deterministic generation, and replay-safe 100/1,000-change
batches. See `docs/validation/phase2_validation_report.md` and the machine-readable evidence.

One command reproduces the integrated gate in an isolated local test database:

```powershell
.\.venv\Scripts\python.exe scripts\with_local_postgres.py -- python scripts\run_all_checks.py --dataset generated\initial
```

## What is implemented

- PostgreSQL 17 DDL for exactly 16 business tables, with 183 columns, 35 foreign keys,
  financial row checks, immutable keys and timestamps, and posted-document protections.
- A seeded Python/Faker generator producing **86,872 rows** by default.
- Disk-backed generation, exact decimal arithmetic, file hashes, scenario IDs, and
  expected financial controls by INR, USD, and EUR.
- An atomic initial loader that verifies input files, stages invoice posting, checks all
  cross-row rules, reconciles money, and commits only after final validation succeeds.
- Transaction commands for supplier/PO/receipt changes, draft invoice edits, posting,
  allocation, full reversals, late business records, and safe draft-leaf deletion.
- Read-only incremental planning and replay-safe batches with 100–1,000 actual row changes.
- Independent source reconciliation, SQL negative tests, Python tests, and recorded results.

The synthetic reporting cut is **2026-11-01** and the default random seed is 42. Those are
deliberate fixed test inputs. Validation reports separately record actual execution time.

## Quick start on Windows PowerShell

Use a 64-bit Python 3.12 installation. These commands are run from this repository's root.
The optional pinned PostgreSQL wheel supplies local server binaries; an existing
PostgreSQL 17 installation can also be selected using `P2P_PG_BIN`.

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[dev,local-postgres]"
.\.venv\Scripts\python.exe scripts\local_postgres.py start
.\.venv\Scripts\python.exe source_database\manage.py init-schema
.\.venv\Scripts\python.exe source_database\manage.py load --dataset generated\initial --report artifacts\phase2\my_initial_load.json
.\.venv\Scripts\python.exe source_database\manage.py validate --dataset generated\initial --report artifacts\phase2\my_validation.json
```

The delivered archive includes the generated initial CSVs. To regenerate them into a
**new output directory** and compare the manifest:

```powershell
.\.venv\Scripts\python.exe -m data_generation.generate_initial_data --config data_generation\config\default.json --output generated\my_initial
```

The local server generates a password and writes it into `.local/postgres/connection.json`.
The source tools read that private file automatically. Do not commit or share `.local`,
`.env`, connection strings, or database credentials. No password is hardcoded in the project.
The server listens only on 127.0.0.1 and uses SCRAM password authentication.

On Linux or macOS, use `python3 -m venv .venv` and `.venv/bin/python` in place of the
PowerShell executable path. The tested environment was Linux, Python 3.12.14, and
PostgreSQL 17.10. Windows commands are provided for reproduction but were not executed here.

## Run the verification gates

With the local PostgreSQL server running:

```powershell
$env:P2P_DSN_FILE = (Resolve-Path .local\postgres\connection.json).Path
.\.venv\Scripts\python.exe -m pytest -q --junitxml=artifacts\phase2\my_pytest_results.xml
.\.venv\Scripts\python.exe -m ruff check .
.\.venv\Scripts\python.exe -m ruff format --check .
.\.venv\Scripts\python.exe scripts\validate_phase2.py --dataset generated\initial --report-dir artifacts\phase2\my_end_to_end
```

Without `P2P_DSN_FILE` or `P2P_DSN`, PostgreSQL integration tests are explicitly skipped;
a skipped suite is not a completed database validation gate.

`validate_phase2.py` creates a uniquely named local test database, loads the complete
baseline, executes 100- and 1,000-change batches, checks exact operation counts and financial
integrity, replays both batches, and verifies that replay changes no source rows or ledger
counts. It drops only the test database it created. Your source database is retained.

For automation environments that isolate networking between commands, start PostgreSQL
and run the command in one process tree:

```bash
python scripts/with_local_postgres.py -- python -m pytest -q
python scripts/with_local_postgres.py -- python scripts/validate_phase2.py --dataset generated/initial
```

This wrapper sets `P2P_DSN_FILE` and stops its server when the command finishes. Give each
parallel test worker a different `--base` directory and, on a shared host, a different
`--port`. Do not run two servers against one data directory.

## Initial dataset and scenarios

| Group | Rows |
|---|---:|
| Six master tables |2,372|
| Requisition headers / lines |6,000 /14,000|
| PO headers / lines |5,000 /12,000|
| Receipt headers / lines |6,000 /12,000|
| Invoice headers / lines |6,500 /13,000|
| Payment headers / allocations |4,500 /5,500|
| **Total** |**86,872**|

The default contains partial receipts, rejected and pending inspection quantities,
partially paid invoices, split invoicing, multi-PO invoices, multi-invoice payments,
unapplied cash, cancellations, late business dates, and full financial reversals.
There are 32 exact duplicate-candidate pairs containing 64 original invoice documents.
These are intentional investigation scenarios, not automatically confirmed business errors.

Actual coverage and denominators are recorded in `docs/validation/generation_test_report.json`.
The generator reports measured coverage rather than silently labelling an approximate
percentage exact. Synthetic tax rates and prices are test assumptions, not legal or
commercial guidance. Banking tokens, email addresses, and names are synthetic.

`data_generation/config/default.json` controls seed, as-of date, and volume scale.
`small.json` gives a smaller development fixture. An integer `volume_scale` increases the
baseline, while custom counts and scenario controls are checked for feasible relationships.
The first version uses exactly two lines per invoice; custom invoice line/header counts
must preserve that rule. Millions of rows are a design target, not a measured performance
claim. A 173,744-row scale-two generation smoke test was completed.

## Apply an incremental batch

Use the full baseline for these scenario plans. The flow intentionally separates planning
from application and creates a designated delete fixture in an earlier commit. That makes
its INSERT and later DELETE observable as separate transactions in the future DMS phase.

```powershell
.\.venv\Scripts\python.exe data_generation\generate_incremental_batches.py prepare-delete --batch-id fixture-demo-001 --at 2026-11-02T12:00:00Z --result artifacts\phase2\fixture-demo.json
```

The returned fixture ID is loaded directly from the result below:

```powershell
$lineId = (Get-Content artifacts\phase2\fixture-demo.json -Raw | ConvertFrom-Json).command_results[0].result.requisition_line_id
.\.venv\Scripts\python.exe data_generation\generate_incremental_batches.py plan --batch-id demo-001 --operations 100 --seed 43 --at 2026-11-02T12:00:00Z --delete-fixture-id $lineId --output artifacts\phase2\demo-001-plan.json
.\.venv\Scripts\python.exe data_generation\generate_incremental_batches.py apply --plan artifacts\phase2\demo-001-plan.json --result artifacts\phase2\demo-001-applied.json
.\.venv\Scripts\python.exe data_generation\generate_incremental_batches.py apply --plan artifacts\phase2\demo-001-plan.json --result artifacts\phase2\demo-001-replay.json
.\.venv\Scripts\python.exe source_database\manage.py validate --report artifacts\phase2\after-demo.json
```

The second application returns `replayed: true`. Reusing a batch ID with different plan
content is rejected. If a dependency changed after planning, regenerate a plan with a new
batch ID from the current source state. Do not delete ledger rows to force a replay.

After source changes, omit `--dataset` from validation: current counts and totals are
expected to differ from the initial CSV baseline. The control ledger records the intended
mutations and before/after hashes. It is source-generator evidence; it is **not DMS CDC
output**, a PostgreSQL WAL position, or a lakehouse checkpoint.

## Key engineering decisions

### One coherent initial commit

The loader refuses nonempty source tables. It verifies canonical CSV paths, hashes, row
counts, and columns before loading. Invoice headers enter as drafts; their lines load
under normal constraints; the final posting states are then applied. Cross-row checks,
independent financial reconciliation, and final fingerprints complete before commit.
Any content validation failure rolls back all 16 tables' inserted rows. No constraints or
triggers are disabled. PostgreSQL sequence advancement can survive a rollback; gaps in IDs
are allowed and are not missing business records.

### Financial corrections retain history

Posted invoices, settled payments, and posted allocations retain their original eligibility.
Corrections create full one-time reversal rows with positive stored amounts and direction -1.
Invoice reversals mirror original lines and reverse active allocations. Payment reversals
offset active allocations. A deallocation leaves the payment settled and creates unapplied cash.

Use `SourceCommands` inside `with conn.transaction():` for source changes. Row constraints
protect individual rows; the command layer locks affected roots and validates totals and
relationships. The pilot serializes cooperating writers with a transaction advisory lock.
Database-owner raw SQL is an administrative path, not a substitute for those source commands.

### Reproducibility has two distinct fingerprints

Seed/configuration/Faker-version plus PK-ordered CSV export yield byte-identical files.
Actual database mutations generate `updated_at`; initial invoice posting therefore changes
that timestamp from its seed representation. Input-file hashes establish file identity.
Post-load PostgreSQL fingerprints establish the actual source cut. Neither is claimed to be
the DMS change sequence. Business control totals reconcile across both representations.

### Money and business dates remain explicit

All money uses Decimal/PostgreSQL NUMERIC; currencies are never summed together. One payment
allocated across multiple invoices is counted once as cash. Business DATE rules use the BU's
named timezone, while source timestamps are timezone-aware and database sessions use UTC.

## Repository map

| Path | Purpose |
|---|---|
|`source_database/ddl/`|Executable tables, mutation guards, machine-readable source contract|
|`source_database/indexes/`|Referencing-FK and source lookup indexes|
|`source_database/manage.py`|Schema initialization, file verification, bootstrap, validation|
|`data_generation/generators/`|Reusable seeded generation modules and controls|
|`data_generation/generate_initial_data.py`|Initial generation CLI|
|`data_generation/generate_incremental_batches.py`|Prepare, plan, and apply incremental changes|
|`src/p2p_source/commands.py`|Locked source transactions and cross-row rules|
|`src/p2p_source/incremental.py`|Planning, preconditions, atomic batch/event ledgers|
|`src/p2p_source/loading.py`|Atomic loading and independent reconciliation|
|`scripts/`|Local PostgreSQL lifecycle and full-phase validation|
|`tests/`|Meaningful generator, loader, financial, failure, and concurrency tests|
|`generated/initial/`|Delivered baseline CSVs and manifest; excluded from Git|
|`docs/data_dictionary.md`|All source fields, types, relationships, and checks|
|`docs/validation/` and `artifacts/phase2/`|Measured, sanitized validation evidence|

## Stop and resume

```powershell
.\.venv\Scripts\python.exe scripts\local_postgres.py stop
```

The data directory remains available for a later start. The tool never automatically
deletes or resets an existing database. To run fresh tests, use the isolated test harness.

## Next phase

Phase 3 will configure RDS and actual DMS full load plus CDC. Before cloud provisioning,
review the AWS account/region and itemized regional estimate. The source fixtures and
operation ledger created here will become the expected evidence for that capture test.

## Primary implementation references

- [PostgreSQL 17 COPY](https://www.postgresql.org/docs/17/sql-copy.html)
- [PostgreSQL 17 numeric types](https://www.postgresql.org/docs/17/datatype-numeric.html)
- [Psycopg3 COPY](https://www.psycopg.org/psycopg3/docs/basic/copy.html)
- [Psycopg3 transaction management](https://www.psycopg.org/psycopg3/docs/basic/transactions.html)
- [Psycopg3 SQL composition](https://www.psycopg.org/psycopg3/docs/api/sql.html)
- [Faker reproducibility](https://faker.readthedocs.io/en/stable/)
- [Optional local PostgreSQL binary package](https://github.com/celerp/celerp-postgres)
