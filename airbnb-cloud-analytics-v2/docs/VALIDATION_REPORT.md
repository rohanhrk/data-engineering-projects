# Validation report

| Check | Result |
|---|---|
| Original CSVs: 200 hosts, 500 listings, 5,000 bookings | PASS offline |
| Generated full: 10 hosts, 20 listings, 100 bookings | PASS offline |
| Incremental, exact duplicate, late-arrival batch generation and validation | PASS offline |
| Invalid and conflicting-version negative cases | Rejected as expected offline |
| Python syntax, YAML syntax, literal dbt references | PASS static checks |
| Five PNG diagrams rendered | PASS |
| dbt parse/build, COPY INTO, snapshots, warehouse reconciliation | Not executed; requires configured dbt/Snowflake/AWS environment |

The uploaded project contains previous dbt artifacts, but these were not treated as validation of the changed code. The bundled Windows virtual environment, generated target/log files and personal connection profile were excluded. Static reference checks do not replace dbt compilation or warehouse execution. Original dependency lock retained without re-resolving it.
