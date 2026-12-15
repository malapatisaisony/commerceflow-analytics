# CommerceFlow Analytics

[![CommerceFlow CI](https://github.com/malapatisaisony/commerceflow-analytics/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/malapatisaisony/commerceflow-analytics/actions/workflows/ci.yml)

An end-to-end batch ELT and analytics project for an e-commerce business, built with **Python, SQL, BigQuery, dbt, Apache Airflow, Docker and Power BI**. It validates six relational source datasets, loads a cloud warehouse and produces dimensional models and business dashboards. A separate incremental customer-history pilot demonstrates replay-safe loading and SCD Type 2.

Built using synthetic data, local infrastructure and BigQuery Sandbox to avoid paid cloud services.

[Architecture](#architecture) | [Design decisions](#engineering-design-decisions) | [Validation](#validation) | [Quickstart](#quickstart) | [Detailed guide](docs/v1-implementation-guide.md)

## Architecture

```mermaid
flowchart LR
    A[Synthetic CSV data] --> B[Python schema validation]
    B --> C[BigQuery raw tables]
    C --> D[dbt staging and intermediate]
    D --> E[Dimensions and facts]
    E --> F[Analytics marts]
    E --> G[Power BI]
    F --> G
    H[Airflow - local Docker] -. orchestrates .-> B
    H -. orchestrates .-> C
    H -. runs dbt build .-> D
    I[Customer change batch] --> J[Change detection and SQLite state]
    J --> K[BigQuery append-only history]
    K --> L[SCD Type 2 and current views]
    H -. manual pilot DAG .-> J
```

The analytics pipeline and incremental customer pilot are separate in V1; the pilot does not yet feed the analytics models.

## Engineering design decisions

- **Full-refresh ELT:** Schema-validated CSVs are loaded using BigQuery batch jobs with `WRITE_TRUNCATE`, followed by dbt transformations. This keeps the baseline reproducible within Sandbox restrictions, at the cost of reprocessing existing records. The six loads are not atomic as a group.
- **Dimensional modeling:** Explicit table grains, conformed dimensions and pre-aggregated line items and payments prevent join fan-out and double counting. SQL reconciliation tests check financial and behavioral consistency.
- **Replay-safe incremental pilot:** An immutable customer change batch, SHA-256 checksums, deterministic BigQuery job IDs and SQLite batch/watermark state support replay detection and reconciliation. SCD Type 2 views use SQL window functions over append-only history. The pilot is limited to one predefined batch and is not a generalized ingestion service.

## Validation

| Area | V1 result |
|---|---|
| Source pipeline | 33,006 deterministic synthetic records across six datasets |
| Warehouse modeling | 22 dbt models: 6 staging, 4 intermediate, 3 dimensions, 4 facts, 5 marts |
| Python and Airflow | 69 Python tests and 16 DAG tests passed |
| BigQuery/dbt | 145 data tests passed in a separate authenticated warehouse run |
| Incremental pilot | 1,015 history rows, 1,010 current customers; replay appended zero rows |
| Power BI | Five report pages; 43 baseline DAX checks passed separately |

[Verified V1 CI run](https://github.com/malapatisaisony/commerceflow-analytics/actions/runs/48440387408) runs Python tests, builds the Airflow Docker image, executes DAG tests, parses dbt offline and validates Power BI project structure. It does not execute live BigQuery jobs or DAX checks. The warehouse and dashboard results above were verified in the development environment, not by CI.

## Dashboard preview

![Executive Overview](docs/screenshots/01_executive_overview.png)

Additional reports: [Sales and product](docs/screenshots/02_sales_product.png) | [Customer analytics](docs/screenshots/03_customer_analytics.png) | [Payment performance](docs/screenshots/04_payment_performance.png) | [Conversion funnel](docs/screenshots/05_conversion_funnel.png)

All displayed business metrics are based on synthetic data. The editable [Power BI project](dashboards/powerbi/CommerceFlow_Analytics.pbip) connects to the warehouse in Import mode; refreshing it requires authorized access to populated reporting tables.

## Repository layout

| Path | Purpose |
|---|---|
| [`src/`](src/) | Data generation, validation, loading and incremental pilot |
| [`dags/`](dags/) | Full-refresh and incremental Airflow workflows |
| [`dbt/`](dbt/) | SQL transformations, dimensional models and data quality tests |
| [`tests/`](tests/) | Python and orchestration tests |
| [`dashboards/powerbi/`](dashboards/powerbi/) | Power BI project and validation query |
| [`docker/`](docker/) | Container image configuration |
| [`.github/workflows/`](.github/workflows/) | Continuous integration |
| [`docs/`](docs/) | Data model, implementation guide and report previews |

## Quickstart

### Offline validation (Windows PowerShell)

Requires Git and Python 3.11. No GCP credentials are needed for these steps.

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
```

Expected V1 results: six validated datasets, 33,006 records, 69 passing Python tests and 16 skipped DAG tests if Airflow is not installed. Run the DAG tests in Docker as documented in the guide.

### Full cloud-backed pipeline

The full workflow also needs Docker Desktop, Google Cloud CLI, an authorized BigQuery development project, and a local dbt profile. V1 uses Windows-oriented setup and project-specific identifiers that must be configured before running cloud loaders. Use a dedicated development dataset: full-refresh loads replace raw table contents. Sandbox quotas, table expiration and DML restrictions apply.

Follow the detailed [BigQuery setup](docs/v1-implementation-guide.md#google-bigquery-setup), [dbt setup](docs/v1-implementation-guide.md#local-dbt-setup), [Airflow setup](docs/v1-implementation-guide.md#docker-and-airflow-setup) and [incremental pilot setup](docs/v1-implementation-guide.md#local-incremental-pipeline-setup). Do not commit credentials or enable paid billing for this demo.

## Limitations and next steps

V1 uses synthetic data and a small fixed baseline. Its daily workflow regenerates the same data; it does not support meaningful date-based backfills. The incremental loader handles a predefined customer batch and scans history, and the SCD2 views are not integrated with dbt facts. Configuration is project-specific, monitoring is limited, and CI does not deploy the system. Power BI is a local report, not a hosted production service.

V2 priorities: generalize incremental processing, integrate historical dimensions into dbt, test failure and recovery paths, support backfills and portable configuration, and benchmark at higher volume. API ingestion, source freshness and cohort/retention analytics are planned, not implemented.

## Documentation

- [Data model and business rules](docs/data_model.md)
- [V1 implementation guide, setup, lineage and validation evidence](docs/v1-implementation-guide.md)
- [Preserved V1 source revision](https://github.com/malapatisaisony/commerceflow-analytics/tree/c099c63)

## Author

Sai Sony Malapati - MS Data Science, Stony Brook University
