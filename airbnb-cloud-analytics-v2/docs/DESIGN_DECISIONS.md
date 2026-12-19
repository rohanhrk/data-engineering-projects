# Design decisions and future improvements

- S3 + COPY stays the ingestion mechanism; no new orchestration. Use storage integration rather than embedding AWS access keys. File load history is not permanent exactly-once protection; key/version merges handle replay independently.
- Bronze scans all staging data for correctness at portfolio scale; for large sources add ingestion metadata, a bounded lookback and periodic reconciliation, with an explicit recovery policy. Source timestamps are assumed to represent version ordering. Same-time conflicts require source correction.
- Silver retains incremental MERGE but scans current Bronze; optimize using changed-key tracking only after measuring query cost.
- SCD2 source is unique entity-grain Silver. Snapshots only observe the latest version at each run. Historical backfill, hard-delete semantics, and source CDC are not implemented.
- OBT uses current descriptions. Fact uses snapshot surrogate keys and current booking measures. Historical reporting must join dimensions on surrogate keys rather than use OBT attributes. Booking history is separately tracked in dim_bookings. Original amount calculation is ambiguous and retained; clarify whether amount is a nightly rate before publication.
- Source CSV `accommodates` is mapped positionally to the original Snowflake column `accomodates` to avoid breaking existing consumers. Rename in a planned migration, not silently.
- Future enhancements: ingestion audit manifest, schema contracts, source version sequencing, metric definitions, warehouse cost monitoring, key-pair authentication and isolated CI validation. These are not implemented or claimed.
