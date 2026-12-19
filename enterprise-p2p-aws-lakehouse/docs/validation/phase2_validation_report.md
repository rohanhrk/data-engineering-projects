# Phase 2 validation report

Completed: 29 November 2026. Scope: local PostgreSQL source, generation, mutation commands,
and reproducibility. AWS services and DMS capture were not exercised.

## Acceptance result

**PASS.** The complete integrated gate ran against PostgreSQL 17.10 and Python 3.12.14.
All 43 Python tests passed, with zero failures, errors, or skips. Ruff lint and formatting
checks passed. All 21 SQL negative cases also passed inside the same reproducible gate with constraints enabled.

| Evidence | Result |
|---|---|
| Business tables / source columns | 16 / 183 |
| Foreign keys / total indexes | 35 / 58 |
| Initial rows loaded and reconciled | 86,872 |
| Input-to-database exact currency controls | Passed for INR, USD, EUR |
| Repeated generation | All 17 files byte-identical |
| Scale-two generation | 173,744 rows; not loaded into PostgreSQL |
| 100-change batch | 19 inserts, 80 updates, 1 delete |
| 1,000-change batch | 169 inserts, 830 updates, 1 delete |
| Identical batch replay | No source-row changes; no duplicate event ledger rows |
| Concurrent allocation test | One of two allocations of 80 against 95 available committed |
| Rollback, reversals, stale plans, and corrupted inputs | Passed |

The full baseline and both incremental cases completed in 23.488 seconds in this particular
local execution. This is not an AWS performance estimate or a production SLA.

## Initial financial controls

All amounts below are synthetic, in each row's currency. No FX conversion is implied.

| Currency | Posted invoice gross | Posted allocations | Outstanding | Settled cash | Unapplied cash |
|---|---:|---:|---:|---:|---:|
| EUR | 48949186.62 | 43232475.22 | 5716711.40 | 43621400.95 | 388925.73 |
| INR | 132537039.36 | 116190571.60 | 16346467.76 | 118803798.44 | 2613226.84 |
| USD | 160936740.73 | 142850517.57 | 18086223.16 | 144212763.20 | 1362245.63 |

Outstanding equals signed posted gross minus signed posted allocations. Unapplied cash
equals signed settled payments minus signed posted allocations. Invoice/payment reversals
are included in the signed measures. Payment transaction amounts are not multiplied by
joining directly to their allocation rows.

## What the evidence establishes

The initial load keeps row constraints and financial guards enabled. Posted invoice headers
are staged as drafts until lines exist. All final cross-row checks, count checks, financial
controls and fingerprints finish before the load commits. The loader refuses to replace an
existing nonempty source. A late COPY failure or final validation failure rolls back the load.

Planning is read-only and reproducible for the same source snapshot and configuration.
Application commits source changes, event hashes, and batch state in one transaction.
Plan preconditions cover row content and relevant allocation/root membership. A repeated
batch is a no-op; a changed payload under the same batch ID or a stale dependency is rejected.
Generated business references include a digest of the complete batch ID to avoid truncation
collisions. Full financial reversals retain original documents and remove active allocations.

## Scenario coverage

Coverage intentionally overlaps. Rates describe this test fixture, not industry averages.

| Scenario | Numerator / denominator | Observed percent |
|---|---:|---:|
| cancelled po headers | 150 / 5,000 | 3.0000% |
| duplicate candidate original invoice documents | 64 / 6,484 | 0.9870% |
| partial payment eligible posted unreversed originals | 1,133 / 5,669 | 19.9859% |
| partial receipt eligible po lines | 2,240 / 11,200 | 20.0000% |
| pending inspection eligible po lines | 560 / 11,200 | 5.0000% |
| po with multiple original invoices | 467 / 4,600 | 10.1522% |
| rejected receipt eligible po lines | 560 / 11,200 | 5.0000% |

## Reproduction and limitations

From the repository root with the pinned dependencies installed:

```bash
python scripts/with_local_postgres.py -- python scripts/run_all_checks.py --dataset generated/initial
```

The wrapper starts an authenticated local PostgreSQL server and runs the checks in the
same process tree. Tests create their own uniquely named databases and remove only those
databases. The configured source database is not reset. Private generated credentials stay
under `.local/`, which is excluded from the delivered archive and Git.

The Linux runtime was tested. Windows PowerShell setup commands are documented but were
not executed here. The optional local PostgreSQL binary distribution is not an AWS runtime
dependency. RDS/DMS compatibility, WAL capture, delete metadata, resume behavior and cost
remain Phase 3 acceptance gates.

The generator uses a disk-backed SQLite spool, while ID lists and scenario metadata grow
with volume. The default has exactly two lines per invoice; incompatible custom counts
are rejected. A million-row throughput or memory benchmark has not been performed.

The generated CSVs are reproducible. Source `updated_at` values reflect actual mutations,
including initial invoice posting, so input CSV hashes differ from post-load source
fingerprints for those rows. These are distinct contracts. Neither is a DMS event sequence.

## Machine-readable evidence

- `artifacts/phase2/acceptance_summary.json`
- `artifacts/phase2/pytest_results.xml`
- `artifacts/phase2/phase2_end_to_end.json`
- `artifacts/phase2/initial_load_report.json`
- `artifacts/phase2/plan_100.json` and `plan_1000.json`
- `artifacts/phase2/applied_100.json` and `applied_1000.json`
- `artifacts/phase2/validation_after_100.json` and `validation_after_1000.json`
- `docs/validation/schema_test_report.json`
- `docs/validation/generation_test_report.json`
- `docs/validation/commands_test_report.json`

## Source index evidence

All five optional lookup indexes were naturally selected for their demonstrated selective
queries: supplier/invoice/date, BU/status/due date, PO BU/order timestamp, payment BU/date,
and invoice/allocation status/time. PostgreSQL returned 2, 71, 69, 26 and 2 rows respectively.
The checks ran read-only without optimizer overrides or statistics changes. Complete plans
and the populated PO-window selection are recorded in `index_query_plans.json`. Local query
timings are diagnostic evidence, not a throughput or AWS performance claim.
