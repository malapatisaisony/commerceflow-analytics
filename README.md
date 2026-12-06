
# CommerceFlow Analytics

A production-style modern data engineering project for processing, validating, transforming, and analyzing e-commerce data.

## Project Overview

CommerceFlow Analytics simulates an end-to-end retail data platform covering customer information, product catalogs, orders, payments, and behavioral events.

The project focuses on reproducible data pipelines, schema enforcement, data quality, cloud warehousing, workflow orchestration, dimensional modeling, and analytics engineering.

## Target Architecture

```mermaid
flowchart TD
    A[Synthetic E-commerce Data] --> B[CSV Source Files]
    B --> C[Python Ingestion and Validation]
    C --> D[BigQuery Batch Loader]
    D --> E[BigQuery Raw Layer]
    E --> F[dbt Staging Models]
    F --> G[dbt Intermediate Models]
    G --> H[Dimensional and Analytics Marts]
    H --> I[Power BI Dashboard]
    J[Apache Airflow] -. Orchestration .-> C
    J -. Orchestration .-> D
    J -. Planned orchestration .-> F
```

Synthetic data generation, Python ingestion, validation, BigQuery raw warehouse loading, and local Apache Airflow orchestration are implemented.

dbt, dimensional modeling, incremental processing, and Power BI are planned components.

## Technology Stack

### Implemented

- Python 3.11
- Faker
- Google BigQuery
- Google Cloud CLI
- Google Cloud BigQuery Python Client
- Application Default Credentials (ADC)
- Apache Airflow 3.4.0
- Docker and Docker Compose
- SQLite (local Airflow metadata)
- Python unittest
- Git and GitHub

### Planned

- SQL transformations
- dbt Core
- GitHub Actions
- Power BI

## Source Datasets

| Dataset | Records | Primary Key |
|---|---:|---|
| Customers | 1,000 | customer_id |
| Products | 20 | product_id |
| Orders | 3,000 | order_id |
| Order Items | 7,414 | order_item_id |
| Payments | 3,512 | payment_id |
| Events | 18,060 | event_id |
| **Total** | **33,006** | |

The behavioral event dataset contains 5,000 customer sessions supporting future conversion funnel and customer engagement analysis.

All datasets are synthetic and reproducible.

## Implemented Features

### Synthetic Data Generation

- Reproducible generation using fixed random seeds
- Customer and product generation
- Relational order and order item generation
- Decimal-based financial calculations
- Payment transactions and full refunds
- Customer behavioral event generation
- Purchase and order attribution

### Python Ingestion

- Centralized source schema definitions
- Explicit data types and nullable fields
- Configurable CSV ingestion
- Header and column count validation
- Data type validation and conversion
- UTC timestamp normalization
- Configurable bounded batch processing
- Contextual error messages
- Structured key-value execution logs
- Unique pipeline run identifiers
- Dataset and batch-level execution metrics
- Failure handling and nonzero exit codes

### BigQuery Warehouse Integration

- Secure authentication using Application Default Credentials
- Programmatic connection to Google BigQuery
- Automated creation of six raw warehouse tables
- Schema-driven BigQuery table definitions
- Source-to-warehouse data type mapping
- Required and nullable field enforcement
- Existing warehouse schema verification
- Repeatable table creation
- Validation of all source datasets before uploading
- Temporary normalized CSV preparation
- Decimal, date, timestamp, boolean, and null serialization
- Batch loading through the BigQuery Python client
- Full-refresh loading using WRITE_TRUNCATE
- Strict loading with zero tolerated malformed records
- Load job completion and output row count validation
- Structured warehouse execution logs
- Independent warehouse record count verification
- Verified repeatable loading without row count growth

### Apache Airflow Orchestration

- Custom Airflow 3.4.0 Docker image using Python 3.11
- Local standalone deployment with SQLite metadata
- Five sequential tasks for generation, validation, table setup, batch loading, and warehouse row count verification
- Daily cron schedule at 16:00 UTC
- Two retries per task with a one-minute retry delay
- Single active DAG run and historical catchup disabled
- Persistent Airflow metadata and task logs in a Docker volume
- Read-only source code, DAG, and Google ADC file mounts
- Local-only web interface and authenticated BigQuery access
- Verified end-to-end manual execution of all five tasks

## BigQuery Warehouse

### Development Environment

| Configuration | Value |
|---|---|
| Google Cloud Project | commerceflow-analytics |
| Raw Dataset | commerceflow_raw |
| Location | US |
| Environment | BigQuery Sandbox |
| Loading Strategy | Full-refresh batch loading |
| Raw Tables | 6 |
| Schema Columns | 50 |
| Verified Records | 33,006 |

### Raw Warehouse Tables

| Table | Columns | Verified Records |
|---|---:|---:|
| customers | 9 | 1,000 |
| products | 8 | 20 |
| orders | 11 | 3,000 |
| order_items | 7 | 7,414 |
| payments | 6 | 3,512 |
| events | 9 | 18,060 |
| **Total** | **50** | **33,006** |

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

The loader uses WRITE_TRUNCATE to replace the contents of each raw table during successful runs.

This prevents records from accumulating across repeated full-refresh loads.

Individual table load jobs are atomic, but the six-table pipeline is not a single atomic transaction.

Incremental loading and historical change tracking are planned for subsequent development phases.

### Verified Warehouse Execution

| Metric | First Run | Second Run |
|---|---:|---:|
| Datasets loaded | 6 | 6 |
| Records loaded | 33,006 | 33,006 |
| Successful load jobs | 6 | 6 |
| Failed load jobs | 0 | 0 |
| Approximate execution time | 25 seconds | 23 seconds |
| Verified warehouse records | 33,006 | 33,006 |

Repeated execution preserved the expected record counts across all six raw warehouse tables.

Execution times reflect observed development runs and are not formal performance benchmarks.

## Apache Airflow Orchestration

Airflow runs locally in Docker. It orchestrates the existing Python modules instead of duplicating their ingestion or loading logic.

The standalone SQLite configuration is for development only, not a production Airflow deployment.

### DAG Workflow

```mermaid
flowchart TD
    A[generate_source_data] --> B[validate_source_data]
    B --> C[create_warehouse_tables]
    C --> D[load_warehouse]
    D --> E[verify_warehouse]
```

### DAG Tasks

| Task | Responsibility |
|---|---|
| generate_source_data | Generate all six synthetic CSV datasets |
| validate_source_data | Run schema validation and bounded batch processing |
| create_warehouse_tables | Create or verify the six raw tables |
| load_warehouse | Execute validated full-refresh BigQuery batch loads |
| verify_warehouse | Compare each source row count with BigQuery table metadata |

### Execution Configuration

| Configuration | Value |
|---|---|
| DAG ID | commerceflow_pipeline |
| Airflow version | 3.4.0 |
| Python version | 3.11 |
| Docker image | commerceflow-airflow:3.4.0 |
| Metadata database | SQLite |
| Local UI | http://localhost:8081 |
| Schedule | `0 16 * * *` (16:00 UTC daily) |
| Catchup | Disabled |
| Maximum active runs | 1 |
| Task retries | 2 |
| Retry delay | 1 minute |

The schedule corresponds to 11:00 AM EST or 12:00 PM EDT in New York.

Docker and Airflow must be running for scheduled execution.

Each run regenerates the synthetic data and replaces the raw table contents. Use a dedicated development dataset.

### Docker Architecture

```mermaid
flowchart TD
    A[Windows Host] --> B[Docker Compose]
    B --> C[Custom Airflow Image]
    C --> D[Airflow API Server]
    C --> E[Airflow Scheduler]
    C --> F[DAG Processor]
    C --> G[Triggerer]
    C --> H[SQLite Metadata]
    E --> I[CommerceFlow DAG]
    I --> J[Python Pipeline]
    J --> K[BigQuery Warehouse]
    L[Local ADC Credentials] -. Read-only mount .-> C
    M[Persistent Docker Volume] --> H
```

### Docker Environment Features

- Custom image based on the official slim Apache Airflow image
- Fixed Airflow and Python versions
- Project dependencies installed during image build
- Dependency compatibility verification using pip check
- Dockerfile-specific build context exclusions
- Read-only DAG and source code mounts
- Writable source data directory
- Persistent Airflow metadata and logs
- Localhost-only web interface
- Limited task parallelism for local development
- Google ADC credentials mounted from outside the repository

### Verified Execution

| Metric | Observed Result |
|---|---:|
| Successful tasks in first manual run | 5/5 |
| Failed tasks in first manual run | 0 |
| Warehouse tables verified | 6 |
| Warehouse records verified | 33,006 |
| Final verification task duration | 4.29 seconds |
| DAG import errors | 0 |

The first manual DAG run completed successfully, including source generation, validation, warehouse setup, data loading, and final warehouse verification.

The daily schedule was recognized by the Airflow UI and verified by a DAG configuration test.

A scheduled run has not been independently verified in the run history.

Observed task duration is not a formal performance benchmark.

## Automated Testing

50 automated tests cover:

### Source Data Validation

- Primary key uniqueness
- Foreign key relationships
- Order and line item financial calculations
- Payment and refund consistency
- Customer session consistency
- Behavioral event sequences
- Purchase-to-order relationships

### Python Ingestion Validation

- Schema validation
- Data type conversion
- Missing and malformed source data
- Duplicate headers
- Required and nullable fields
- Batch processing
- Pipeline failure handling

### BigQuery Integration Logic

- Warehouse schema conversion
- Data type mapping
- Nullable field configuration
- Decimal serialization
- Date and timestamp serialization
- Boolean and null serialization
- Validated dataset preparation
- Missing source file handling
- Successful load job handling
- Load configuration validation
- Row count mismatch detection
- Prevention of uploads when source validation fails

### Airflow DAG Configuration

- DAG discovery and import validation
- Expected task IDs
- Sequential task dependencies
- Cron schedule configuration
- Historical catchup configuration
- Maximum active run configuration
- Task retry count
- Task retry delay

### Test Summary

| Test Suite | Tests |
|---|---:|
| Synthetic data generation | 5 |
| Payment validation | 6 |
| Event validation | 8 |
| Python ingestion | 12 |
| BigQuery integration logic | 13 |
| Airflow DAG configuration | 6 |
| **Total** | **50** |

Verified results from separate executions:

```text
Local source, ingestion, and BigQuery tests:

Ran 44 tests in 0.779s
OK

Airflow DAG tests inside Docker:

Ran 6 tests in 6.689s
OK
```

The Airflow-specific tests are skipped when Airflow is not installed in the local Python environment.

Run them inside the Airflow container to verify all 50 tests across both environments.

BigQuery unit tests use mock objects and temporary local files.

Running the automated test suite does not require Google Cloud authentication for the test logic.

Actual BigQuery integration was verified separately through successful cloud load jobs and warehouse record count checks.

Airflow configuration tests inspect the DAG without triggering warehouse loads.

The end-to-end DAG run was verified separately in the Airflow UI.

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
|-- .gitignore
|-- README.md
`-- requirements.txt
```

## Getting Started

### 1. Clone the repository

```powershell
git clone https://github.com/malapatisaisony/commerceflow-analytics.git
cd commerceflow-analytics
```

### 2. Create a virtual environment

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```

### 3. Install dependencies

```powershell
python -m pip install -r requirements.txt
```

### 4. Generate source datasets

```powershell
python src/generate_data.py
python src/generate_payments.py
python src/generate_events.py
```

### 5. Run the local ingestion pipeline

```powershell
python -m src.run_ingestion --batch-size 1000
```

Expected results:

- 6 datasets validated
- 33,006 records processed
- 36 batches processed
- Successful pipeline completion

### 6. Run automated tests

```powershell
python -m unittest discover -s tests -v
```

Latest verified local result before adding DAG tests: 44 passing tests.

Airflow tests require the Docker environment and are skipped if Airflow is not installed locally.

See the Airflow setup below for running the six additional DAG tests.

## Google BigQuery Setup

The following steps are required only when running the cloud warehouse components.

### 1. Create a Google Cloud project

Open the Google Cloud Console:

https://console.cloud.google.com/bigquery

Create a Google Cloud project and access BigQuery using the sandbox environment.

This implementation was developed using:

- Project ID: commerceflow-analytics
- Location: US

Users reproducing the project should use their own Google Cloud project ID.

### 2. Create the raw dataset

Create a BigQuery dataset with:

- Dataset ID: commerceflow_raw
- Data location: US

### 3. Install Google Cloud CLI

Installation instructions:

https://cloud.google.com/sdk/docs/install

Initialize the CLI:

```powershell
gcloud init
```

Select the appropriate Google Cloud project.

Compute Engine is not required for this pipeline.

### 4. Configure application authentication

```powershell
gcloud auth application-default login
```

Application Default Credentials allow the Python client to authenticate without hardcoded credentials.

Authentication files must remain outside the repository.

### 5. Configure the warehouse connection

The current development configuration is defined in:

```text
src/create_bigquery_tables.py
```

Update PROJECT_ID, DATASET_ID, and LOCATION if using a different Google Cloud environment.

The loader imports these shared configuration values.

Environment-based configuration is planned as part of future deployment improvements.

### 6. Create the warehouse tables

```powershell
python -m src.create_bigquery_tables
```

Expected results:

```text
Ready: customers | 9 columns
Ready: products | 8 columns
Ready: orders | 11 columns
Ready: order_items | 7 columns
Ready: payments | 6 columns
Ready: events | 9 columns

Total tables: 6
Total columns: 50

BigQuery table setup completed successfully.
```

### 7. Load validated data into BigQuery

```powershell
python -m src.load_bigquery
```

Expected final log message:

```text
event=warehouse_load_completed status=success datasets=6 records=33006
```

Warning: The loader uses full-refresh loading and replaces the contents of the configured raw tables.

Use a dedicated development dataset.

### 8. Verify warehouse record counts

Inspect the six tables in the BigQuery console.

Alternatively, retrieve table metadata using Python:

```python
from google.cloud import bigquery

client = bigquery.Client(
    project="commerceflow-analytics"
)

dataset_id = (
    "commerceflow-analytics.commerceflow_raw"
)

total_records = 0

for table in client.list_tables(dataset_id):

    metadata = client.get_table(table.reference)

    print(
        f"{table.table_id}: "
        f"{metadata.num_rows:,} records"
    )

    total_records += metadata.num_rows

print(f"Total: {total_records:,} records")
```

Expected total: 33,006 records.

## Local Airflow Setup

The following instructions are intended for Windows and PowerShell.

Complete the BigQuery project, dataset, and ADC setup first.

Install and start Docker Desktop with Linux containers enabled.

The configuration was verified on an 8 GB Windows laptop using a lightweight standalone Airflow deployment. Resource requirements may vary.

### 1. Verify Docker

```powershell
docker info --format '{{.ServerVersion}}'
docker compose version
```

Development environment:

- Docker Engine 29.8.0
- Docker Compose 5.5.1
- Approximately 3.70 GiB available Docker memory

### 2. Configure project and credentials

Update PROJECT_ID, DATASET_ID, and LOCATION in:

```text
src/create_bigquery_tables.py
```

Set GOOGLE_CLOUD_PROJECT in docker-compose.yml to match your project ID.

Verify that the local ADC file exists without printing its contents:

```powershell
Test-Path "$env:APPDATA\gcloud\application_default_credentials.json"
```

Expected result:

```text
True
```

The Compose configuration mounts that file read-only at:

```text
/opt/credentials/adc.json
```

It also sets GOOGLE_APPLICATION_CREDENTIALS.

The credentials are not copied into the repository or Docker image.

Only use this mount in a trusted local development environment.

Read-only access prevents modification but still grants the container access to the credentials.

### 3. Build the custom Airflow image

```powershell
docker build -f docker/Dockerfile.airflow -t commerceflow-airflow:3.4.0 .
```

The Dockerfile extends the official slim Airflow image, installs project dependencies, and runs pip check.

Its Dockerfile-specific ignore file restricts the build context.

### 4. Verify the Airflow image

```powershell
docker run --rm commerceflow-airflow:3.4.0 airflow version
```

Expected result:

```text
3.4.0
```

Verified project dependency versions:

| Dependency | Version |
|---|---|
| Apache Airflow | 3.4.0 |
| Faker | 40.63.0 |
| Google Cloud BigQuery | 3.47.1 |
| tzdata | 2026.6 |

### 5. Validate Docker Compose configuration

```powershell
docker compose config --quiet
```

Expected result: No configuration errors.

### 6. Verify Docker-to-BigQuery authentication

```powershell
docker compose run --rm --no-deps airflow python -c "from google.cloud import bigquery; client = bigquery.Client(project='commerceflow-analytics'); dataset = client.get_dataset('commerceflow-analytics.commerceflow_raw'); print('Docker to BigQuery connection successful'); print('Dataset:', dataset.dataset_id); print('Location:', dataset.location)"
```

Expected result:

```text
Docker to BigQuery connection successful
Dataset: commerceflow_raw
Location: US
```

Adjust the project and dataset identifiers if using a different environment.

### 7. Start Airflow

```powershell
docker compose up -d
docker compose ps
```

Open the local Airflow dashboard:

http://localhost:8081

The interface is bound to 127.0.0.1 on the host.

Airflow initializes its local metadata database and generates an admin password during standalone startup.

On Windows, copy the generated admin password privately to the clipboard:

```powershell
(docker compose exec -T airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated | ConvertFrom-Json).admin | Set-Clipboard
```

Sign in using:

- Username: admin
- Password: privately copied generated password

Do not share or commit passwords, credentials, or secret-bearing logs.

Use a unique password.

### 8. Verify DAG discovery

```powershell
docker compose exec airflow airflow dags list
```

```powershell
docker compose exec airflow airflow dags list-import-errors
```

Expected results:

- commerceflow_pipeline is listed
- No DAG import errors

A Graphviz warning may appear in the slim image. It did not prevent DAG discovery or successful pipeline execution.

### 9. Execute the pipeline

Open the Dags page in the Airflow dashboard.

Enable commerceflow_pipeline and trigger a single run.

Inspect the Graph view and task execution logs.

All five tasks should succeed.

Expected warehouse verification:

```text
[SUCCESS] customers: 1,000 records
[SUCCESS] products: 20 records
[SUCCESS] orders: 3,000 records
[SUCCESS] order_items: 7,414 records
[SUCCESS] payments: 3,512 records
[SUCCESS] events: 18,060 records

Warehouse verification successful: 33,006 records
```

The DAG is configured with a daily schedule.

Enabling it also allows scheduled execution.

Set schedule=None in the DAG and keep it unpaused if manual execution only is preferred.

Avoid running the standalone loader or generators concurrently with an active DAG run because they share the source files and raw tables.

### 10. Run Airflow DAG tests

```powershell
Get-Content -Raw tests\test_airflow_dag.py | docker compose exec -T airflow python -
```

Expected result:

```text
Ran 6 tests in ...s

OK
```

This command tests DAG configuration inside Docker without executing the ingestion tasks.

### 11. Monitor Airflow

Check running containers:

```powershell
docker compose ps
```

Inspect container logs locally:

```powershell
docker compose logs --tail 100 airflow
```

Check container resource usage:

```powershell
docker stats --no-stream commerceflow-airflow
```

Inspect individual task execution logs through the Airflow dashboard.

Logs may contain sensitive information. Review them locally before sharing.

### 12. Stop the Airflow environment

When no tasks are running:

```powershell
docker compose stop
```

### 13. Resume the Airflow environment

```powershell
docker compose up -d
```

The named airflow_home volume preserves local Airflow metadata, configuration, and logs.

Do not use docker compose down -v unless you intend to remove that persisted state.

The data directory bind mount holds the generated CSV files.

## Scheduling and Failure Handling

The CommerceFlow pipeline uses the following scheduling and execution configuration:

```python
schedule="0 16 * * *"
catchup=False
max_active_runs=1
```

Default task configuration:

```python
default_args={
    "owner": "commerceflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}
```

The pipeline executes tasks sequentially.

Python subprocesses use check=True so that unsuccessful script execution results in an Airflow task failure.

Airflow can retry failed tasks according to the configured retry policy.

Successful downstream execution depends on the completion of upstream tasks.

The full-refresh loading strategy allows repeated warehouse loads without increasing the expected record counts.

However, the pipeline does not provide a single atomic transaction across all six warehouse tables.

## Security and Cost Management

- Synthetic data only
- No hardcoded passwords or access tokens
- Application Default Credentials for authentication
- Credentials stored outside the Git repository
- Generated source CSV files excluded from Git
- BigQuery sandbox used for development
- No additional paid cloud services required by the current implementation
- Batch loading instead of streaming ingestion
- Metadata-based warehouse row count verification
- Local Airflow deployment with UI bound to localhost
- ADC mounted read-only from outside the repository
- Local Airflow credentials stored in its persistent volume
- Restricted Docker build context
- Non-root Airflow container user
- Local development authentication

The project targets a zero-cost development environment.

### BigQuery Sandbox Limitations

The sandbox has usage quotas and feature restrictions, including automatic table expiration after 60 days.

Streaming ingestion and DML statements such as MERGE are not supported in the sandbox.

The current implementation uses full-refresh batch loading to accommodate these restrictions.

Future incremental processing and dimensional modeling will be evaluated against sandbox capabilities before introducing additional cloud services.

Official sandbox documentation:

https://cloud.google.com/bigquery/docs/sandbox

### Airflow Deployment Limitations

The current standalone deployment uses SQLite and local Docker resources.

It is designed for development, learning, and portfolio demonstration.

It is not a production Airflow deployment.

Scheduled execution depends on the local Docker environment remaining available.

A future production deployment would require evaluating a production-grade metadata database, executor, authentication configuration, monitoring, and deployment infrastructure.

## Data Model

Source dataset definitions, primary keys, foreign keys, and event business rules are documented in [docs/data_model.md](docs/data_model.md).

## Implementation Roadmap

### Phase 1: Project Foundation

- [x] Project foundation
- [x] Git and GitHub repository
- [x] Python virtual environment
- [x] Repository organization

### Phase 2: Synthetic Data Generation

- [x] Source data modeling
- [x] Customer and product generation
- [x] Order and order item generation
- [x] Payment and refund generation
- [x] Behavioral event generation
- [x] Automated source data validation

### Phase 3: Python Ingestion

- [x] Python CSV ingestion
- [x] Schema and data type validation
- [x] Configurable batch processing
- [x] Logging and error handling
- [x] Execution metadata logging
- [x] Automated ingestion tests

### Phase 4: BigQuery Warehouse

- [x] Google BigQuery integration
- [x] Secure cloud authentication
- [x] Automated warehouse table creation
- [x] Full-refresh warehouse loading
- [x] Warehouse record count verification
- [x] Repeatable warehouse loading verification
- [x] Automated BigQuery unit tests

### Phase 5: Apache Airflow

- [x] Custom Airflow Docker image
- [x] Docker Compose configuration
- [x] Dockerized ingestion environment
- [x] Secure Docker-to-BigQuery authentication
- [x] Persistent local Airflow metadata
- [x] Apache Airflow orchestration
- [x] Five-task CommerceFlow DAG
- [x] Task dependency management
- [x] Task retry configuration
- [x] Daily schedule configuration and validation
- [x] End-to-end manual DAG execution
- [x] Warehouse verification through Airflow
- [x] Automated Airflow DAG tests
- [ ] Independently verify scheduled DAG execution

### Phase 6: dbt Transformations

- [ ] dbt project configuration
- [ ] BigQuery adapter integration
- [ ] Source definitions
- [ ] Staging models
- [ ] Intermediate models
- [ ] Dimensional and star-schema modeling
- [ ] Fact and dimension tables
- [ ] Warehouse data quality tests
- [ ] Source freshness and data lineage
- [ ] Analytics marts

### Phase 7: Incremental ELT

- [ ] Incremental warehouse loading
- [ ] Change tracking
- [ ] Slowly Changing Dimensions
- [ ] Dedicated persistent ingestion execution metadata
- [ ] Incremental processing validation

### Phase 8: Analytics and Dashboard

- [ ] Business KPI definitions
- [ ] Revenue and sales analytics
- [ ] Customer analytics
- [ ] Product analytics
- [ ] Power BI dashboard

### Phase 9: CI/CD and Documentation

- [ ] GitHub Actions CI/CD
- [ ] Automated pipeline checks
- [ ] Environment-based configuration
- [ ] Final architecture documentation
- [ ] Reproducibility verification
- [ ] Project demonstration

## Planned Analytics

- Revenue and sales performance
- Customer retention
- Customer cohort analysis
- Conversion funnel analysis
- Customer lifetime value
- Product performance
- Payment and refund analysis

## Current Status

The synthetic data generation, local Python ingestion, BigQuery raw warehouse, and local Apache Airflow orchestration components are implemented and tested.

The warehouse contains 33,006 validated synthetic records across six raw tables and 50 schema columns.

Repeated full-refresh loads have been verified to preserve the expected warehouse record counts.

All 50 automated tests have passed across separate local and Docker test executions.

The five-task Airflow DAG successfully completed an end-to-end manual run and verified all six warehouse row counts.

Daily scheduling is configured and tested. A scheduled run has not been independently verified in the run history.

Airflow persists its orchestration metadata and logs locally.

Custom ingestion execution metadata is still captured through logs rather than a dedicated metadata table.

The next development phase introduces dbt transformations, SQL staging and intermediate models, and dimensional analytics.

Incremental loading, analytics marts, dashboarding, and CI/CD remain planned.
