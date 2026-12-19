# Phase 12.2: full-baseline historical order analytics

Phase 12.1's live fixture build verified four views and 29 data tests at commit `5d6b4d0`. This milestone extends that same event-time modeling to the original 1,000-customer baseline and 3,000 curated V1 order facts.

The V1 raw customers and curated `commerceflow_analytics.fact_orders` are queried read-only. The V2 runner creates a separate labelled append-only `commerceflow_incremental_v2.customers_history_analytics` table with the same schema and independent local manifest. The original five-row V2 validation history and fixture models remain unchanged.

## Integration design

Read and validate the actual baseline and order IDs/customer IDs/order timestamps. Select 50 deterministic customers who have at least two distinct orders; set a synthetic segment change at their second distinct order timestamp. This deliberate simulated history exercises historical and current-version attribution; the original generator only supplies signup state. The five immutable batches contain 1,000 baseline rows, 25 changes, 25 changes, 50 stale versions (zero appends), and a header-only no-op. Expected: 1,050 history rows, 1,000 customer IDs, five committed manifests, three nonempty load manifests, and no additional replay appends.

Input CSV bytes, the order-identity/timestamp fingerprint and SQLite manifest persist in the Git-ignored `data/v2_analytics_validation/` directory. The implementation rejects input drift. Keep them and do not reset state or enable billing.

## dbt analytics

Three new views in the isolated V2 dataset:
- `dim_customers_scd2_analytics_v2` - historical versions.
- `fact_orders_asof_analytics_v2` - the complete original order fact columns plus event-time customer version and match status.
- `mart_customer_segment_asof_v2` - order counts and payment/item measures by event-time customer segment.

Data tests check dimension grain, intervals, source fact equality across order identifiers and key financial measures, full match coverage, no order fan-out, and mart reconciliation. An independent Python lookup compares the exact segment and validity start for all 3,000 order IDs after the live dbt build. This is a synthetic demonstration on a real warehouse, not a claim of observed historical customer changes.

## Run

From the repository root:
```powershell
.\.venv\Scripts\python.exe -m src.validate_main_analytics_v2
.\.venv\Scripts\python.exe -m src.prepare_dbt_v2
.\.venv-dbt\Scripts\dbt.exe build --project-dir dbt_v2 --profiles-dir dbt_v2
.\.venv\Scripts\python.exe -m src.validate_main_analytics_v2 --verify-facts
```

The commands recheck unlinked billing; use one writer and keep V1 input tables stable during execution. The build reads the original V1 fact view of data, not a separately persisted copy of every V1 monetary field, so rerunning after a V1 refresh requires explicit revalidation. Sandbox expiration and permissions can block execution. The project-specific profile is intentional for this sandbox milestone. Four offline tests cover simulated full-baseline loading, replay, source drift and invalid source order data. Actual BigQuery and dbt results must be verified before claiming live success.
