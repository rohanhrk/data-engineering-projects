# Interview guide

**Why ELT?** Raw files are loaded into Snowflake first, then SQL transformations run using Snowflake compute through dbt.

**How do retries work?** Immutable S3 keys, COPY load metadata and Bronze business-key MERGE reduce duplicate effects. Exact duplicates are tolerated; conflicting same-time versions fail preflight.

**How do late arrivals work?** We compare latest source version per key, not a global high watermark. New keys with older timestamps are accepted. Older versions of an existing key do not replace the latest state. Historical reconstruction is a separate problem.

**Why snapshots?** They preserve observed entity changes; direct Silver input ensures one row per business key. Fact uses validity intervals to find a version, with explicit coverage checks.

**Why both FACT and OBT?** OBT simplifies current-state reporting; the fact exposes historical dimension keys and booking-grain measures. Do not claim historical revenue semantics until the booking amount contract is confirmed.

**How would this scale?** Measure warehouse query profiles, reduce full staging scans using reliable ingestion metadata and changed-key extraction, and tune compute after measurement. Multi-cluster warehouses address concurrency rather than automatically speeding up a single query.

**What is implemented versus future work?** Use the validation report to distinguish local tests from cloud execution. No orchestration service was introduced.
