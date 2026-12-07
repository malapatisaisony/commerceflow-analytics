
# CommerceFlow Analytics

A production-style, end-to-end modern data engineering and analytics platform built using Python, Google BigQuery, Apache Airflow, dbt, and Docker.

## Project Overview

CommerceFlow Analytics simulates an e-commerce data platform that processes customer information, product catalogs, orders, payments, refunds, and behavioral events.

The project demonstrates schema-driven ingestion, cloud data warehousing, dimensional modeling, analytics engineering, automated data quality testing, and workflow orchestration.

### Project Highlights

| Metric | Result |
|---|---:|
| Synthetic source records | 33,006 |
| Raw BigQuery tables | 6 |
| Source schema fields | 50 |
| dbt transformation models | 22 |
| Staging and intermediate views | 10 |
| Physical transformation tables | 12 |
| Business analytics marts | 5 |
| Airflow pipeline tasks | 6 |
| Python automated tests | 44 |
| Airflow automated tests | 8 |
| dbt data quality tests | 145 |
| Total verified automated tests | 197 |
| Integrated dbt build | 167/167 successful |

The platform targets a zero-cost local and cloud development environment using BigQuery Sandbox.

## Architecture

```mermaid
flowchart TD
    A[Synthetic E-commerce Data] --> B[CSV Source Files]
    B --> C[Python Ingestion and Validation]
    C --> D[BigQuery Batch Loader]
    D --> E[BigQuery Raw Layer]
    E --> F[dbt Staging Models]
    F --> G[dbt Intermediate Models]
    G --> H[Dimensions and Fact Tables]
    H --> I[Business Analytics Marts]
    I -. Planned .-> J[Power BI Dashboards]
    K[Apache Airflow] -. Orchestrates .-> A
    K -. Orchestrates .-> C
    K -. Orchestrates .-> D
    K -. Orchestrates dbt build .-> F
```

The ingestion, warehouse, transformation, data quality, and orchestration layers are implemented and tested.

Incremental processing, Power BI dashboards, and CI/CD remain planned.

## Technology Stack

### Implemented

| Technology | Purpose |
|---|---|
| Python 3.11 | Data generation and ingestion |
| Faker | Synthetic data generation |
| SQL | Warehouse transformations |
| Google BigQuery | Cloud data warehouse |
| Google Cloud CLI | Cloud configuration and authentication |
| Application Default Credentials | Secure local authentication |
| Apache Airflow 3.4.0 | Workflow orchestration |
| dbt Core 1.12.8 | SQL transformations and testing |
| dbt BigQuery 1.12.5 | BigQuery adapter |
| Docker | Containerized execution |
| Docker Compose | Local infrastructure management |
| SQLite | Local Airflow metadata database |
| unittest | Python and Airflow testing |
| Git and GitHub | Version control |

### Planned

- Incremental ELT processing
- Power BI
- GitHub Actions CI/CD

## Source Datasets

| Dataset | Primary Key | Records | Columns |
|---|---|---:|---:|
| Customers | customer_id | 1,000 | 9 |
| Products | product_id | 20 | 8 |
| Orders | order_id | 3,000 | 11 |
| Order Items | order_item_id | 7,414 | 7 |
| Payments | payment_id | 3,512 | 6 |
| Events | event_id | 18,060 | 9 |
| **Total** | | **33,006** | **50** |

The behavioral event dataset contains 5,000 customer sessions supporting conversion funnel and engagement analysis.

All records are synthetic and reproducible.

Detailed source schemas and business rules are documented in [docs/data_model.md](docs/data_model.md).

## Implemented Features

### Synthetic Data Generation

- Reproducible generation using fixed random seeds.
- Relational customer, product, order, and order item datasets.
- Decimal-based financial calculations.
- Payment transactions and full-order refunds.
- Customer behavioral event generation.
- Session-based customer journeys.
- Purchase-to-order attribution.
- Automated source data validation.

### Python Ingestion Framework

- Centralized schema definitions.
- Explicit source data types and nullable fields.
- CSV header and column validation.
- Data type conversion and validation.
- UTC timestamp normalization.
- Configurable bounded batch processing.
- Contextual validation errors.
- Structured key-value execution logs.
- Unique execution identifiers.
- Dataset-level and batch-level metrics.
- Failure handling with nonzero exit codes.

### BigQuery Warehouse Loading

- Application Default Credentials authentication.
- Automated creation of six raw warehouse tables.
- Schema-driven BigQuery table definitions.
- Existing table schema verification.
- Validation of all source datasets before uploading.
- Temporary normalized CSV preparation.
- Decimal, date, timestamp, boolean, and null serialization.
- BigQuery batch load jobs.
- Strict loading with zero tolerated malformed records.
- Full-refresh loading using WRITE_TRUNCATE.
- Load job completion and output row count validation.
- Independent warehouse record count verification.
- Repeatable loading without accumulating duplicate records.

### Apache Airflow Orchestration

- Custom Airflow Docker image.
- Six sequential pipeline tasks.
- Daily cron-based scheduling.
- Configurable retry policies.
- Persistent local orchestration metadata.
- Isolated dbt Python environment.
- Read-only DAG, source code, and dbt project mounts.
- Secure Google ADC credential mount.
- Automated dbt transformations and data quality testing.
- Failure propagation through subprocess exit codes.
- Verified integrated ELT execution.

### dbt Analytics Engineering

- Six source definitions.
- Six staging models.
- Four intermediate models.
- Three dimension tables.
- Four fact tables.
- Five business analytics marts.
- Explicit model dependencies using ref() and source().
- Dimensional modeling and defined table grains.
- Generic and singular SQL tests.
- Composite-key uniqueness validation.
- Financial and behavioral reconciliation.
- Interactive documentation and data lineage.

## BigQuery Warehouse

### Development Configuration

| Configuration | Value |
|---|---|
| Google Cloud project | commerceflow-analytics |
| Raw dataset | commerceflow_raw |
| Analytics dataset | commerceflow_analytics |
| Location | US |
| Development environment | BigQuery Sandbox |
| Loading strategy | Full-refresh batch loading |
| Raw tables | 6 |
| Verified source records | 33,006 |

### Warehouse Loading Workflow

```mermaid
flowchart TD
    A[Local CSV Files] --> B[Schema Validation]
    B --> C[Bounded Batch Processing]
    C --> D[Data Type Conversion]
    D --> E[Temporary Validated CSV Files]
    E --> F[BigQuery Batch Load Jobs]
    F --> G[Raw Warehouse Tables]
    G --> H[Row Count Verification]
```

All six datasets are validated before warehouse loading begins.

Individual table load jobs are atomic. However, the full six-table loading workflow is not a single atomic transaction.

### Verified Loading Results

| Metric | First Run | Second Run |
|---|---:|---:|
| Datasets loaded | 6 | 6 |
| Records loaded | 33,006 | 33,006 |
| Successful load jobs | 6 | 6 |
| Failed load jobs | 0 | 0 |
| Approximate duration | 25 seconds | 23 seconds |

Execution times represent observed development runs rather than formal performance benchmarks.

## dbt Transformation Architecture

| Layer | Models | Materialization |
|---|---:|---|
| Staging | 6 | View |
| Intermediate | 4 | View |
| Dimensions | 3 | Table |
| Facts | 4 | Table |
| Analytics marts | 5 | Table |
| **Total** | **22** | |

### Staging Models

The staging layer standardizes raw warehouse data while preserving source-level record grains.

| Model | Responsibility |
|---|---|
| stg_customers | Standardize customer attributes |
| stg_products | Standardize product information |
| stg_orders | Normalize order records |
| stg_order_items | Standardize order item records |
| stg_payments | Normalize payment transactions |
| stg_events | Standardize behavioral events |

### Intermediate Models

| Model | Grain | Responsibility |
|---|---|---|
| int_order_payments | Order | Aggregate payment transactions and refunds |
| int_order_items | Order | Aggregate quantities and merchandise amounts |
| int_orders_enriched | Order | Combine order, item, and payment measures |
| int_customer_sessions | Session | Aggregate behavioral events and funnel stages |

Intermediate models aggregate related records before joining them, reducing the risk of join fanout and inflated financial measures.

## Dimensional Warehouse

### Dimension Tables

| Model | Grain | Verified Records |
|---|---|---:|
| dim_customers | Customer | 1,000 |
| dim_products | Product | 20 |
| dim_date | Calendar date | 1,333 |

### Fact Tables

| Model | Grain | Verified Records |
|---|---|---:|
| fact_orders | Order | 3,000 |
| fact_order_items | Order line item | 7,414 |
| fact_payments | Payment transaction | 3,512 |
| fact_sessions | Customer session | 5,000 |

### Dimensional Relationships

```mermaid
flowchart LR
    C[dim_customers] --> O[fact_orders]
    C --> I[fact_order_items]
    C --> P[fact_payments]
    C --> S[fact_sessions]
    D[dim_date] --> O
    D --> I
    D --> P
    D --> S
    R[dim_products] --> I
```

Shared customer and date dimensions support consistent reporting across multiple business processes.

Product-level reporting uses the order item fact table.

The current customer and product dimensions represent current attributes. Historical Slowly Changing Dimensions are not yet implemented.

## Business Analytics Marts

| Model | Grain | Verified Records |
|---|---|---:|
| mart_daily_sales | Calendar date | 1,333 |
| mart_product_performance | Product | 20 |
| mart_customer_analytics | Customer | 1,000 |
| mart_payment_performance | Payment date and method | 2,093 |
| mart_conversion_funnel | Session date, device, and traffic source | 3,629 |

### Daily Sales Analytics

- Daily order and purchase counts.
- Cancellation and refund counts.
- Merchandise sales and discounts.
- Gross and net payment collections.
- Average order value.
- Order refund rate.
- Cancellation rate.
- Calendar completeness, including inactive dates.

### Product Performance Analytics

- Product-level merchandise sales.
- Ordered and purchased quantities.
- Refunded quantities and merchandise amounts.
- Average selling price.
- Product and category rankings.
- Product-level refund and discount rates.

### Customer Analytics

- Purchasing and non-purchasing customers.
- Repeat purchase behavior.
- Customer segmentation.
- Purchase frequency and recency.
- Customer tenure.
- Historical customer value.
- Session engagement.
- Customer value rankings.

Historical customer value represents cumulative net collected payments, not a prediction of future customer lifetime value or profit.

### Payment Performance Analytics

- Payment method performance.
- Successful, failed, pending, and refund transactions.
- Resolved payment attempts.
- Payment success and failure rates.
- Gross collections and refunds.
- Net collected payments.
- Average successful payment and refund amounts.

### Conversion Funnel Analytics

- Session-based conversion stages.
- Device performance.
- Traffic source performance.
- Cart and checkout abandonment.
- Funnel stage drop-offs.
- Session duration and engagement.
- Overall and stage-level conversion rates.

## Verified Business Metrics

The following results were calculated from the synthetic development dataset.

### Financial Performance

| Metric | Verified Result |
|---|---:|
| Total orders | 3,000 |
| Historical purchases | 2,001 |
| Refunded orders | 512 |
| Cancelled orders | 495 |
| Pending orders | 504 |
| Gross collected payments | $2,705,461.27 |
| Payment refunds | $666,253.85 |
| Net collected payments | $2,039,207.42 |
| Net purchased merchandise | $1,878,946.86 |
| Average order value | $1,352.05 |
| Cancellation rate | 16.50% |
| Order refund rate | 25.59% |

### Customer Performance

| Metric | Verified Result |
|---|---:|
| Registered customers | 1,000 |
| Purchasing customers | 871 |
| Repeat customers | 593 |
| One-time customers | 278 |
| Non-purchasing customers | 129 |
| Engaged customers | 989 |
| Repeat purchase rate | 68.08% |
| Average historical customer value | $2,039.21 |

### Product Category Performance

| Category | Net Merchandise Sales |
|---|---:|
| Clothing | $725,067.33 |
| Home | $631,505.41 |
| Electronics | $273,008.24 |
| Accessories | $249,365.88 |

### Payment Performance

| Metric | Verified Result |
|---|---:|
| Total payment transactions | 3,512 |
| Successful transactions | 2,001 |
| Failed transactions | 495 |
| Refund transactions | 512 |
| Pending transactions | 504 |
| Payment methods | 5 |
| Payment success rate | 80.17% |
| Payment failure rate | 19.83% |
| Average refund amount | $1,301.28 |

### Conversion Funnel

| Stage | Sessions |
|---|---:|
| Page view | 5,000 |
| Product view | 4,276 |
| Add to cart | 3,585 |
| Checkout started | 3,198 |
| Purchase | 2,001 |

Overall session conversion rate: 40.02%.

### Metric Definitions

- Historical purchases include orders that were subsequently refunded.
- Payment success rate uses successful and failed payment attempts as its denominator.
- Pending and refund transactions are excluded from resolved payment attempts.
- Cash collections are attributed to actual payment transaction dates in payment reporting.
- Merchandise sales exclude taxes and shipping charges.
- Refund amounts are stored as positive deductions in analytical financial measures.
- Conversion rates are calculated using session counts rather than individual event counts.
- Cart and checkout abandonment can overlap.
- Ratios must be recalculated from underlying measures when changing reporting grain.
- Distinct customer and order counts are not additive across arbitrary reporting groups.
- Product and customer marts represent the full available historical dataset.

All business metrics are illustrative results from synthetic data, not real commercial performance.

## Apache Airflow Orchestration

### DAG Workflow

```mermaid
flowchart TD
    A[generate_source_data] --> B[validate_source_data]
    B --> C[create_warehouse_tables]
    C --> D[load_warehouse]
    D --> E[verify_warehouse]
    E --> F[build_dbt_models]
    F --> G[Analytics Warehouse]
```

### DAG Tasks

| Task | Responsibility |
|---|---|
| generate_source_data | Generate six synthetic source datasets |
| validate_source_data | Validate source records and schemas |
| create_warehouse_tables | Create or verify raw BigQuery tables |
| load_warehouse | Execute validated batch loading |
| verify_warehouse | Reconcile source and warehouse row counts |
| build_dbt_models | Build dbt models and execute data quality tests |

### Execution Configuration

| Configuration | Value |
|---|---|
| DAG ID | commerceflow_pipeline |
| Airflow version | 3.4.0 |
| Schedule | 0 16 * * * |
| Schedule timezone | UTC |
| Catchup | Disabled |
| Maximum active runs | 1 |
| Task retries | 2 |
| Retry delay | 1 minute |
| Metadata database | SQLite |
| Local UI | http://localhost:8081 |

The daily schedule corresponds to 11:00 AM EST or 12:00 PM EDT in New York.

Docker and Airflow must remain running for scheduled execution.

### Dependency Isolation

The custom Docker image contains two isolated Python environments:

1. The Airflow environment for orchestration and Python ingestion.
2. A dedicated virtual environment for dbt transformations.

The dbt executable is located at:

```text
/home/airflow/dbt-venv/bin/dbt
```

The dbt project is mounted read-only at:

```text
/opt/commerceflow/dbt
```

Generated dbt artifacts and logs are redirected to writable temporary directories.

### Verified Integrated Execution

On December 7, 2026, the updated Airflow pipeline successfully executed its final dbt transformation task.

| Metric | Result |
|---|---:|
| Table models | 12 |
| View models | 10 |
| Data quality tests | 145 |
| Successful dbt resources | 167 |
| Failed resources | 0 |
| Skipped resources | 0 |
| Warnings | 0 |
| dbt execution duration | 108.57 seconds |

Verified dbt execution summary:

```text
Completed successfully

Done. PASS=167 WARN=0 ERROR=0 SKIP=0
NO-OP=0 REUSED=0 TOTAL=167
```

The successful final task followed the preceding ingestion and warehouse verification tasks in the sequential DAG.

The observed duration is not a formal performance benchmark.

## Automated Testing

### Test Summary

| Test Suite | Tests |
|---|---:|
| Synthetic data generation | 5 |
| Payment validation | 6 |
| Event validation | 8 |
| Python ingestion | 12 |
| BigQuery integration logic | 13 |
| Airflow DAG configuration and execution logic | 8 |
| dbt source tests | 12 |
| dbt staging tests | 38 |
| dbt intermediate tests | 18 |
| dbt dimensional tests | 42 |
| dbt analytics tests | 35 |
| **Total** | **197** |

### Python Testing Coverage

- Source data integrity.
- Primary and foreign key consistency.
- Financial calculations.
- Payment and refund business rules.
- Session consistency.
- Schema validation.
- Data type conversion.
- Required and nullable fields.
- Batch processing.
- Error handling.
- BigQuery schema conversion.
- Serialization and load configuration.
- Mocked load job behavior.

### Airflow Testing Coverage

- DAG discovery and parsing.
- Expected six-task structure.
- Sequential task dependencies.
- Schedule configuration.
- Retry configuration.
- dbt execution command.
- Subprocess failure propagation.

Airflow tests use mocking to validate dbt execution logic without issuing actual cloud queries.

### dbt Testing Coverage

- Primary key uniqueness.
- Required field validation.
- Referential integrity.
- Accepted business values.
- Composite-key uniqueness.
- Source and transformation row count reconciliation.
- Order and line item financial consistency.
- Payment and refund consistency.
- Event sequence validation.
- Purchase attribution.
- Dimensional completeness.
- Financial and behavioral reconciliation.
- Business KPI validation.

### Analytics Reconciliation

All five business marts have dedicated reconciliation tests:

- analytics_daily_sales_reconciliation
- analytics_product_reconciliation
- analytics_customer_reconciliation
- analytics_payment_reconciliation
- analytics_funnel_reconciliation

Expected measures are independently recalculated from underlying warehouse tables and compared at the relevant reporting grain.

Bidirectional EXCEPT DISTINCT comparisons detect missing, unexpected, and incorrect records. Separate uniqueness tests detect duplicates.

### Verified Testing Results

Python tests:

```text
44 tests passed
```

Airflow tests:

```text
Ran 8 tests in 4.124s

OK
```

dbt build:

```text
PASS=167 WARN=0 ERROR=0 SKIP=0 TOTAL=167
```

The 197-test total represents verification across Python, Docker-based Airflow, and dbt executions. It does not represent 197 tests executed in a single command.

## Repository Structure

```text
commerceflow-analytics/
|-- .github/
|   `-- workflows/
|-- dags/
|   `-- commerceflow_pipeline.py
|-- dashboards/
|-- data/
|-- dbt/
|   |-- models/
|   |   |-- staging/
|   |   |-- intermediate/
|   |   `-- marts/
|   |-- tests/
|   `-- dbt_project.yml
|-- docker/
|   |-- Dockerfile.airflow
|   `-- Dockerfile.airflow.dockerignore
|-- docs/
|   `-- data_model.md
|-- src/
|   |-- generate_data.py
|   |-- generate_payments.py
|   |-- generate_events.py
|   |-- schemas.py
|   |-- ingestion.py
|   |-- run_ingestion.py
|   |-- create_bigquery_tables.py
|   `-- load_bigquery.py
|-- tests/
|   |-- test_generated_data.py
|   |-- test_payments.py
|   |-- test_events.py
|   |-- test_ingestion.py
|   |-- test_bigquery.py
|   `-- test_airflow_dag.py
|-- docker-compose.yml
|-- requirements.txt
|-- requirements-dbt.txt
|-- .gitignore
`-- README.md
```

Local credentials, virtual environments, generated datasets, and dbt execution artifacts are excluded from version control.

## Getting Started

The following instructions use Windows and PowerShell.

### Prerequisites

- Python 3.11
- Git
- Docker Desktop
- Google Cloud CLI
- Google Cloud project with BigQuery access

### 1. Clone the Repository

```powershell
git clone https://github.com/malapatisaisony/commerceflow-analytics.git
cd commerceflow-analytics
```

### 2. Configure Python

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

### 3. Generate Synthetic Data

```powershell
python src/generate_data.py
python src/generate_payments.py
python src/generate_events.py
```

### 4. Validate Source Data

```powershell
python -m src.run_ingestion --batch-size 1000
```

Expected results:

- Six datasets validated.
- 33,006 source records processed.
- 36 batches processed.

### 5. Execute Python Tests

```powershell
python -m unittest discover -s tests -v
```

The local environment should execute 44 Python tests.

Airflow-specific tests are skipped when Airflow is not installed locally. Run those tests inside Docker.

## Google BigQuery Setup

### 1. Create a Google Cloud Project

Open:

https://console.cloud.google.com/bigquery

Create a dedicated development project.

The original development project uses:

```text
commerceflow-analytics
```

Users reproducing the project should configure their own project ID.

### 2. Create BigQuery Datasets

Create the following datasets in the US multi-region:

```text
commerceflow_raw
commerceflow_analytics
```

### 3. Configure Google Cloud Authentication

Install Google Cloud CLI:

https://cloud.google.com/sdk/docs/install

Then run:

```powershell
gcloud init
gcloud auth application-default login
```

Select your Google Cloud project.

Compute Engine is not required.

### 4. Configure Project Identifiers

Update the relevant configuration in:

```text
src/create_bigquery_tables.py
docker-compose.yml
dbt/models/staging/_sources.yml
dbt/profiles.yml
```

Use your own project ID and keep source and analytics dataset locations consistent.

The current implementation uses development-specific project configuration. Environment-based configuration is planned.

### 5. Create Raw Tables

```powershell
python -m src.create_bigquery_tables
```

### 6. Load Source Data

```powershell
python -m src.load_bigquery
```

Expected result:

```text
event=warehouse_load_completed status=success datasets=6 records=33006
```

Warning: The current loader replaces the contents of the configured raw tables through WRITE_TRUNCATE.

Always use a dedicated development dataset.

## Local dbt Setup

### 1. Create an Isolated Environment

```powershell
deactivate
python -m venv .venv-dbt
.\.venv-dbt\Scripts\Activate.ps1
python -m pip install -r requirements-dbt.txt
python -m pip check
```

### 2. Configure the dbt Profile

Create a local file:

```text
dbt/profiles.yml
```

Example configuration:

```yaml
commerceflow_analytics:
  target: dev
  outputs:
    dev:
      type: bigquery
      method: oauth
      project: YOUR_GOOGLE_CLOUD_PROJECT
      dataset: commerceflow_analytics
      location: US
      threads: 2
      priority: interactive
      job_execution_timeout_seconds: 300
      job_retries: 1
      maximum_bytes_billed: 1000000000
```

Replace the project placeholder with your actual Google Cloud project ID.

The profile remains local and is excluded from Git.

### 3. Verify Connectivity

```powershell
dbt debug --project-dir dbt --profiles-dir dbt
```

Expected result:

```text
All checks passed!
```

### 4. Build Models and Run Tests

```powershell
dbt build --project-dir dbt --profiles-dir dbt
```

Expected result:

```text
PASS=167 WARN=0 ERROR=0 SKIP=0 TOTAL=167
```

### 5. Run Data Tests Separately

```powershell
dbt test --project-dir dbt --profiles-dir dbt
```

### 6. List Transformation Models

```powershell
dbt ls --resource-type model --output name --project-dir dbt --profiles-dir dbt
```

Expected model count: 22.

## Docker and Airflow Setup

Complete the BigQuery and dbt profile configuration before starting the integrated pipeline.

### 1. Start Docker Desktop

Verify Docker:

```powershell
docker info --format '{{.ServerVersion}}'
docker compose version
```

### 2. Verify Google ADC Credentials

```powershell
Test-Path "$env:APPDATA\gcloud\application_default_credentials.json"
```

Expected result:

```text
True
```

The credentials are mounted read-only inside the container at:

```text
/opt/credentials/adc.json
```

The credentials are not copied into the Docker image.

### 3. Build the Custom Image

```powershell
docker build -f docker/Dockerfile.airflow -t commerceflow-airflow:3.4.0 .
```

### 4. Validate Docker Compose

```powershell
docker compose config --quiet
```

### 5. Start Airflow

```powershell
docker compose up -d
docker compose ps
```

Open:

http://localhost:8081

### 6. Sign In

For the local Simple Auth Manager deployment, copy the generated admin password privately:

```powershell
(docker compose exec -T airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated | ConvertFrom-Json).admin | Set-Clipboard
```

Username: admin

Paste the generated password into the login form.

Never share or commit credentials.

### 7. Verify Containerized dbt

```powershell
docker compose exec -T airflow /home/airflow/dbt-venv/bin/dbt --version
```

```powershell
docker compose exec -T airflow /home/airflow/dbt-venv/bin/dbt debug --project-dir /opt/commerceflow/dbt --profiles-dir /opt/commerceflow/dbt
```

### 8. Verify DAG Discovery

```powershell
docker compose exec -T airflow airflow dags list
```

```powershell
docker compose exec -T airflow airflow dags list-import-errors
```

Expected results:

- commerceflow_pipeline is discovered.
- No DAG import errors.

A Graphviz warning may appear in the slim Airflow image without preventing DAG execution.

### 9. Run Airflow Tests

```powershell
Get-Content -Raw tests\test_airflow_dag.py | docker compose exec -T airflow python -
```

Expected result:

```text
Ran 8 tests

OK
```

### 10. Execute the Integrated Pipeline

Open the Airflow UI.

Enable commerceflow_pipeline and trigger a single DAG run.

Inspect all six tasks and their logs.

The final dbt task should build 22 models and execute 145 data quality tests.

Do not run the standalone generators, warehouse loader, or dbt build concurrently with an active DAG run.

### 11. Monitor the Environment

```powershell
docker compose ps
docker compose logs --tail 100 airflow
docker stats --no-stream commerceflow-airflow
```

Review logs privately before sharing them.

### 12. Stop Airflow

When no pipeline tasks are running:

```powershell
docker compose stop
```

Restart using:

```powershell
docker compose up -d
```

The named airflow_home volume preserves local Airflow metadata and logs.

Do not use docker compose down -v unless you intend to delete persisted Airflow state.

## dbt Documentation and Data Lineage

Generate interactive warehouse documentation:

```powershell
dbt docs generate --project-dir dbt --profiles-dir dbt
```

Launch the documentation server:

```powershell
dbt docs serve --project-dir dbt --profiles-dir dbt --port 8082
```

Open:

http://localhost:8082

The documentation provides:

- Source table definitions.
- Model descriptions.
- Warehouse column schemas.
- Data quality tests.
- Compiled SQL.
- Upstream and downstream model dependencies.
- Interactive data lineage.

Generated artifacts include:

```text
dbt/target/index.html
dbt/target/manifest.json
dbt/target/catalog.json
```

Documentation generation and the interactive lineage graph have been verified locally.

Generated artifacts remain excluded from Git. They can be recreated using the provided commands.

Stop the documentation server using Ctrl+C.

## Scheduling and Failure Handling

The DAG executes sequentially and allows one active DAG run at a time.

Both Python ingestion and dbt execution use subprocess calls with check=True.

Unsuccessful commands raise exceptions, allowing Airflow to retry or fail the affected task.

Downstream tasks depend on successful upstream completion.

dbt build executes models and tests in dependency order. Failed upstream tests can prevent dependent models from building.

The current architecture does not provide a single atomic transaction across all raw and transformed warehouse tables.

Incremental recovery and persistent ingestion audit metadata remain planned improvements.

## Security and Cost Management

- Synthetic data only.
- No hardcoded passwords or access tokens.
- Application Default Credentials for cloud authentication.
- Read-only Google credential mount.
- Credentials stored outside the repository.
- Generated source files excluded from Git.
- Local dbt profiles excluded from Git.
- Restricted Docker build context.
- Non-root Airflow container user.
- Read-only transformation source code.
- Localhost-only Airflow interface.
- BigQuery Sandbox development.
- Batch loading instead of streaming ingestion.
- Configured dbt maximum bytes billed per query.
- Isolated Python dependency environments.

The project targets zero-cost development. Usage remains subject to BigQuery Sandbox quotas and restrictions.

### BigQuery Sandbox Limitations

- Limited storage and query processing quotas.
- Automatic table expiration after 60 days.
- No streaming ingestion.
- DML restrictions, including MERGE.
- Incremental strategies must account for sandbox limitations.

Official documentation:

https://cloud.google.com/bigquery/docs/sandbox

### Airflow Deployment Limitations

The standalone Airflow deployment uses SQLite and local Docker resources.

It is intended for development, learning, and portfolio demonstration rather than a production deployment.

A production implementation would require evaluating:

- Production metadata databases and executors.
- Secure deployment authentication.
- Secret management.
- Infrastructure monitoring and alerting.
- High availability.
- Persistent execution metadata.
- Failure recovery and operational controls.

### Warehouse Modeling Limitations

- Current loading uses full refresh rather than incremental processing.
- Customer and product dimensions do not maintain historical versions.
- Source freshness monitoring is not yet implemented.
- Historical customer value is not predictive CLV.
- Business metrics are derived from synthetic data.
- Power BI dashboards are not yet implemented.

## Implementation Roadmap

### Phase 1: Project Foundation

- [x] Repository organization
- [x] Python development environment
- [x] Git and GitHub configuration

### Phase 2: Synthetic Data Generation

- [x] Relational source data modeling
- [x] Customer and product generation
- [x] Orders and order items
- [x] Payments and refunds
- [x] Behavioral event generation
- [x] Automated source validation

### Phase 3: Python Ingestion

- [x] Schema-driven ingestion
- [x] Data type validation
- [x] Configurable batch processing
- [x] Structured execution logging
- [x] Failure handling
- [x] Automated ingestion tests

### Phase 4: BigQuery Warehouse

- [x] BigQuery integration
- [x] Secure cloud authentication
- [x] Automated raw table creation
- [x] Full-refresh batch loading
- [x] Warehouse row count verification
- [x] Repeatable loading verification

### Phase 5: Apache Airflow

- [x] Custom Airflow Docker image
- [x] Docker Compose environment
- [x] DAG orchestration
- [x] Task dependencies
- [x] Daily schedule configuration
- [x] Task retry policies
- [x] Manual pipeline execution
- [x] Automated DAG tests

### Phase 6: dbt Transformations

- [x] dbt project configuration
- [x] BigQuery adapter integration
- [x] Source definitions
- [x] Six staging models
- [x] Four intermediate models
- [x] Three dimension tables
- [x] Four fact tables
- [x] Five analytics marts
- [x] Generic data quality tests
- [x] Singular SQL tests
- [x] Composite-key uniqueness tests
- [x] Financial and behavioral reconciliation
- [x] Complete dbt build
- [x] Containerized dbt environment
- [x] Airflow and dbt integration
- [x] Integrated ELT execution
- [x] Interactive dbt documentation
- [x] Data lineage verification

### Phase 7: Incremental ELT

- [ ] Sandbox-compatible incremental loading strategy
- [ ] Watermark-based change processing
- [ ] Duplicate prevention
- [ ] Idempotency validation
- [ ] Historical dimension strategy
- [ ] Source freshness monitoring
- [ ] Persistent execution metadata
- [ ] Failure recovery
- [ ] Incremental processing tests

### Phase 8: Power BI Analytics

- [x] Business KPI definitions
- [x] Sales analytics marts
- [x] Product analytics marts
- [x] Customer analytics marts
- [x] Payment analytics marts
- [x] Conversion funnel analytics marts
- [ ] Power BI connectivity
- [ ] DAX measures
- [ ] Interactive dashboard development
- [ ] Dashboard validation

### Phase 9: CI/CD and Documentation

- [ ] GitHub Actions CI/CD
- [ ] Automated repository checks
- [ ] Environment-based configuration
- [ ] Final architecture documentation
- [ ] Reproducibility verification
- [ ] Project screenshots and demonstration

## Current Status

CommerceFlow Analytics currently implements a complete full-refresh ELT architecture using Python, BigQuery, Airflow, dbt, and Docker.

The system processes 33,006 synthetic records across six source datasets and produces 22 transformation models, including five business analytics marts.

A total of 197 automated tests have been verified across Python, Airflow, and dbt.

The integrated Airflow dbt task successfully executed 167 resources with zero errors, warnings, or skipped resources.

Interactive dbt documentation and data lineage are available.

The next development phase focuses on incremental ELT processing while preserving the project's zero-cost development target.

## Author

Sai Sony Malapati

MS in Data Science, Stony Brook University

GitHub: https://github.com/malapatisaisony
