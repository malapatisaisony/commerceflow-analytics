# Phase 14: HTTP API ingestion and source freshness

Phase 13 passed the live three-window backfill with 209 verified order rows, zero replay appends, 163 Python tests passed and 16 Docker-only tests skipped (commit `6f603d3`).

This phase adds a reproducible, simulated supplier inventory HTTP API, served only on loopback by the standard library. It is an actual paginated HTTP transfer, not a third-party commercial service. It supplies 20 synthetic product inventory records corresponding to the original catalog. The endpoint accepts a UTC snapshot date and a cursor; seven records per page produce three pages. The client bounds request timeout, response size and number of pages, retries transient 429/5xx and network failures, and rejects moving/repeated cursors, malformed schemas and duplicate products.

The isolated BigQuery `inventory_api_snapshots_v2` table stores immutable daily snapshots, including the actual UTC extraction timestamp. Durable JSON plans store the source checksum, exact normalized payload, deterministic load job ID, target incarnation and status. A same-date replay verifies the payload and never appends again. An interrupted append resumes from the saved payload/job or reconciles already-present rows. Missing metadata, source drift or recreation of an existing table fail closed. Use one writer; preserve the ignored `data/v2_inventory_api/` state.

The dbt V2 project adds `stg_inventory_api_v2` and `mart_product_inventory_v2`; the latter joins the latest API inventory to the original read-only product catalog. Tests validate one row per product, quantities, and full snapshot coverage. The source freshness check uses `extracted_at` (actual ingestion time, not synthetic business event time): warning after 24 hours, error after 48 hours. Freshness requires periodically ingesting new UTC dates. It does not claim that the supplier's upstream business system is current.

## Reproduce

```powershell
.\.venv\Scripts\python.exe -m src.catalog_api_v2 --live
.\.venv\Scripts\python.exe -c "from src.validate_live_v2 import check_billing; check_billing()"
.\.venv-dbt\Scripts\dbt.exe source freshness --project-dir dbt_v2 --profiles-dir dbt_v2 --select source:inventory_api
.\.venv-dbt\Scripts\dbt.exe build --project-dir dbt_v2 --profiles-dir dbt_v2 --select +mart_product_inventory_v2 source:inventory_api source:inventory_product_catalog
```

Billing is required to remain disabled and unlinked. The target is isolated, and V1 is read-only. Sandbox expiration, local metadata integrity and available quotas remain operational constraints. The only HTTP API deployed by this phase is the local synthetic fixture; using an external business API would require a new documented source contract and credentials if applicable. Nine offline tests cover HTTP pagination, retry, schema, replay and recovery. Live warehouse, dbt and freshness results must be verified separately.
