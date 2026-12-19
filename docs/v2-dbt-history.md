# Phase 12.1: customer history and point-in-time analytics

Phase 11.4 completed a live sandbox validation on five immutable batches. Three appended five customer-history rows; two were no-ops. All five replayed with no append calls. Its billing-guard fix was committed at `4e6802d`. The full local Python suite reported 144 passing tests and 16 skipped Airflow tests.

This separate dbt project reads only the V2 history table and creates four views in the dedicated V2 validation dataset. It never targets V1 analytics datasets or modifies the append-only history table. The profile contains no secrets. The demo orders are deliberately synthetic SQL fixtures, not V1 order facts.

## Models

- `dim_customers_scd2_v2`: one version per customer and update timestamp. The stable version key is the customer ID plus epoch microseconds. Validity is half-open: `[valid_from, valid_to)`; the latest version has no upper bound.
- `dim_customers_current_v2`: one latest version per customer.
- `demo_orders_v2`: eight order fixtures covering boundary timestamps, late-arriving customers, and missing history.
- `fact_orders_customer_asof_v2`: left joins each order to the version valid when the order occurred; unmatched events remain visible rather than being silently discarded.

Tests enforce raw version uniqueness, dimensional grain, validity intervals, one current version per customer, exact fixture versions, per-order grain and amount reconciliation, and exact expected baseline totals. Expected output: five historical versions, three current customers, eight orders, six matched, two unmatched, total order amount 360.

## Execution

Only run in the existing unlinked sandbox. Preserve the Phase 11.4 warehouse and local manifest. From the repository root:

```powershell
.\.venv-dbt\Scripts\dbt.exe parse --project-dir dbt_v2 --profiles-dir dbt_v2
.\.venv\Scripts\python.exe -m src.prepare_dbt_v2
.\.venv-dbt\Scripts\dbt.exe build --project-dir dbt_v2 --profiles-dir dbt_v2
```

Stop if the billing or target guard fails. Never enable billing for this demo. The guard checks the dedicated dataset label/location, history schema and existing relation types before building. It does not provide distributed locking; run one writer/build at a time. The separate project's ignored target/log files include generated lineage artifacts.

## Scope

This is a historical-dimension integration on a dedicated fixture, not yet a migration of real V1 fact models or automated Airflow orchestration. Current customer state and historical order attribution are intentionally different views of the data. Six offline Python tests exercise the SQL logic in SQLite with explicit compatibility shims and mock the target guard. These are not BigQuery syntax or live dbt tests. Live dbt test results must be verified before claiming this milestone is complete.
