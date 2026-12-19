# CommerceFlow Analytics

[![CommerceFlow CI](https://github.com/malapatisaisony/commerceflow-analytics/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/malapatisaisony/commerceflow-analytics/actions/workflows/ci.yml)

End-to-end e-commerce analytics engineering project using **Python, SQL, BigQuery, dbt, Apache Airflow, Docker and Power BI**. The project combines a reproducible batch ELT warehouse with replay-safe incremental customer history, event-time dimensional attribution, date-window backfills, paginated HTTP ingestion and customer retention analytics.

Built with synthetic data, local infrastructure and a billing-disabled BigQuery Sandbox. No production customer data or paid cloud infrastructure is required for this demonstration.

[Architecture](#architecture) | [Validation](#validation) | [Dashboards](#dashboards) | [Quickstart](#quickstart) | [Engineering notes](#engineering-notes)

## Architecture

```mermaid
flowchart LR
    CSV[Synthetic CSV sources] --> VALIDATE[Python schema validation]
    VALIDATE --> RAW[BigQuery raw tables]
    RAW --> DBT[dbt staging and intermediate]
    DBT --> STAR[Star schema dimensions and facts]
    STAR --> MART[Analytics marts]
    MART --> BI[Power BI: five pages]
    AIR[Airflow V1] -. orchestrates .-> VALIDATE
    AIR -. orchestrates .-> DBT
    BATCH[Immutable customer change batches] --> STATE[SQLite manifest and change detection]
    STATE --> HISTORY[Append-only customer history]
    HISTORY --> SCD[SCD Type 2 views]
    SCD --> ASOF[Event-time order fact]
    STAR --> ASOF
    ASOF --> COHORT[Cohort and retention marts]
    COHORT --> HTML[HTML dashboard and CSV]
    API[Local synthetic paginated HTTP API] --> SNAP[Inventory snapshots]
    SNAP --> INVENTORY[dbt inventory mart and freshness]
    STAR --> BACKFILL[Isolated date-window backfill]
```

V1 is the full-refresh baseline. V2 runs independently against an isolated warehouse dataset and reads the original facts; it does not overwrite V1 warehouse tables or the Power BI model. The V2 host orchestrator checks billing status before each live stage. The manual V2 Airflow DAG runs credential-free contract checks.

## Engineering highlights

- **Incremental ELT:** immutable batch inputs, checksums, durable SQLite manifests, per-key event-time change detection, deterministic load jobs, fail-closed recovery and exact replay reconciliation.
- **Historical dimensional modeling:** SCD Type 2 intervals, current customer views and as-of attribution of 3,000 curated orders to the correct customer version.
- **Backfills:** explicit disjoint date windows with persisted run state; replay verifies existing warehouse rows without duplicates.
- **API ingestion:** a local synthetic supplier HTTP API, three pages per 20-product snapshot, immutable snapshots, inventory coverage tests and dbt source freshness.
- **Analytics:** star schema, sales/customer/payment/funnel marts, purchase cohorts and consecutive-month retention. Incomplete final months are excluded from cohort metrics.
- **Operations:** fail-fast host orchestration, structured local run journals, offline Airflow quality gates, dbt parsing and automated CI regression checks.

## Validation

| Area | Verified result |
|---|---|
| V1 data pipeline | 33,006 synthetic source rows across six datasets |
| V1 models and tests | 22 dbt models; 145 warehouse data tests passed |
| V1 Power BI | Five report pages; 43 baseline DAX checks passed |
| V2 customer history | 1,050 history versions for 1,000 customers; exact replay adds zero rows |
| V2 order attribution | All 3,000 orders independently reconciled against Python event-time logic |
| V2 backfill demo | 209 orders across three windows; replay adds zero rows |
| V2 API | 20 products, three HTTP pages; source freshness passed |
| V2 cohort analytics | 1,649 customer-month rows, 364 cohort cells and 34 calendar months independently reconciled |
| V2 local benchmark | 115,000 versions, 105,000 distinct customers and zero replay appends |
| Final live V2 build | [Machine-generated validation evidence](docs/v2-validation-results.json) |

[Historical V1 CI evidence](https://github.com/malapatisaisony/commerceflow-analytics/actions/runs/48440387408). CI runs Python regression tests, network-isolated Airflow task validation, offline dbt parsing and artifact checks. It does **not** authenticate to BigQuery, run DAX, or deploy infrastructure; live warehouse and Power BI checks were performed separately.

### Local scale benchmark

[Measured results](docs/benchmark-v2.json) from the developer's Windows environment: 100,000 initial customers, 10,000 updates and 5,000 inserts; 115,000 verified history versions in 6.362 seconds, about 18,075 versions/second, with 1.425 seconds for exact replay. The real incremental runner uses SQLite manifests and an indexed in-memory warehouse adapter. This measures local processing, not BigQuery throughput or distributed production scale.

## Dashboards

![Executive Overview](docs/screenshots/01_executive_overview.png)

Power BI: [Sales and product](docs/screenshots/02_sales_product.png) | [Customer analytics](docs/screenshots/03_customer_analytics.png) | [Payment performance](docs/screenshots/04_payment_performance.png) | [Conversion funnel](docs/screenshots/05_conversion_funnel.png)

V2 retention: [HTML dashboard source](docs/cohort-retention.html) (download and open in a browser) | [Cohort CSV](docs/cohort-retention.csv) | [Monthly retention CSV](docs/monthly-retention.csv).

The [editable Power BI project](dashboards/powerbi/CommerceFlow_Analytics.pbip) uses Import mode. Refresh requires access to populated V1 reporting tables. The V2 retention report is a standalone, verified static HTML snapshot.

## Quickstart

### Offline validation (Windows PowerShell)

Requires Git and Python 3.11. No cloud credentials are needed.

```powershell
git clone https://github.com/malapatisaisony/commerceflow-analytics.git
cd commerceflow-analytics
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe src/generate_data.py
.\.venv\Scripts\python.exe src/generate_payments.py
.\.venv\Scripts\python.exe src/generate_events.py
.\.venv\Scripts\python.exe -m src.run_ingestion --batch-size 1000
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
.\.venv\Scripts\python.exe -m src.validate_portfolio_v2
```

Airflow-specific tests are skipped on a host without Airflow and executed separately in the Docker CI job. To reproduce the scale benchmark independently:

```powershell
.\.venv\Scripts\python.exe -m src.benchmark_incremental_v2 --output data/benchmark-local.json
```

### Warehouse-backed validation

The V1 baseline must be populated first. The full workflow needs Google Cloud CLI, application default credentials for the dedicated project, the existing SQLite manifests and immutable batches, and an isolated dbt environment. Start with the [V1 implementation guide](docs/v1-implementation-guide.md) and follow the [V2 orchestration runbook](docs/v2-orchestration.md). The live V2 command stops unless billing is disabled and the target is verified. Do not enable paid billing.

## Repository layout

| Path | Purpose |
|---|---|
| [src/](src/) | Generators, schema validation, ingestion, incremental and V2 orchestration |
| [dbt/](dbt/) | V1 dimensional model and marts |
| [dbt_v2/](dbt_v2/) | V2 historical, inventory and retention views/tests |
| [dags/](dags/) | Airflow workflow and offline V2 quality gate |
| [tests/](tests/) | Unit, orchestration, recovery and data contract tests |
| [dashboards/powerbi/](dashboards/powerbi/) | Editable baseline Power BI report |
| [docker/](docker/) | Airflow/dbt environment |
| [docs/](docs/) | Runbooks, evidence and dashboard snapshots |

## Engineering notes

- [Warehouse data model and business rules](docs/data_model.md)
- [Incremental architecture and batch manifest](docs/v2-batch-manifest.md)
- [Historical dimensional integration](docs/v2-main-analytics.md)
- [Date-window backfill](docs/v2-order-backfill.md)
- [API inventory ingestion and freshness](docs/v2-inventory-api.md)
- [Cohort analytics and benchmark](docs/v2-cohort-retention.md)
- [V2 orchestration and recovery runbook](docs/v2-orchestration.md)
- [V1 implementation guide](docs/v1-implementation-guide.md) and [preserved V1 release](https://github.com/malapatisaisony/commerceflow-analytics/tree/v1.0.0)

## Limitations

The dataset and HTTP supplier are synthetic. The warehouse environment is project-specific and subject to Sandbox quotas and data expiration. The original full-refresh V1 ingestion is not atomic across tables. V2 assumes a single writer and retained local manifest state; its host lock is not a distributed lock. The benchmark uses an in-memory warehouse adapter; Airflow V2 validation is offline, while live runs are triggered on the host. There is no managed deployment or production SLA. Power BI is a local report, and the cohort report is a static snapshot. These constraints are intentional for a no-paid-billing portfolio demonstration.

## Author

Sai Sony Malapati — MS Data Science, Stony Brook University
