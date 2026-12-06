
# CommerceFlow Analytics

A production-style modern data engineering project for
processing, validating, transforming, and analyzing
e-commerce data.

## Project Overview

CommerceFlow Analytics simulates an end-to-end retail
data platform covering customer information, product
catalogs, orders, payments, and behavioral events.

The project focuses on reproducible data pipelines,
schema enforcement, data quality, cloud warehousing,
dimensional modeling, and analytics engineering.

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
    J -. Orchestration .-> F
```

Synthetic data generation, Python ingestion, validation,
and BigQuery raw warehouse loading are implemented.

Apache Airflow, dbt, dimensional modeling, incremental
processing, and Power BI are planned components.

## Technology Stack

### Implemented

- Python 3.11
- Faker
- Google BigQuery
- Google Cloud CLI
- Google Cloud BigQuery Python Client
- Application Default Credentials (ADC)
- Python unittest
- Git and GitHub

### Planned

- SQL transformations
- Apache Airflow
- dbt Core
- Docker and Docker Compose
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

The behavioral event dataset contains 5,000
customer sessions supporting future conversion
funnel and customer engagement analysis.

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

All six datasets are validated before warehouse
loading begins.

The loader uses WRITE_TRUNCATE to replace the
contents of each raw table during successful runs.

This prevents records from accumulating across
repeated full-refresh loads.

Individual table load jobs are atomic, but the
six-table pipeline is not a single atomic transaction.

Incremental loading and historical change tracking
are planned for subsequent development phases.

### Verified Warehouse Execution

| Metric | First Run | Second Run |
|---|---:|---:|
| Datasets loaded | 6 | 6 |
| Records loaded | 33,006 | 33,006 |
| Successful load jobs | 6 | 6 |
| Failed load jobs | 0 | 0 |
| Approximate execution time | 25 seconds | 23 seconds |
| Verified warehouse records | 33,006 | 33,006 |

Repeated execution preserved the expected record
counts across all six raw warehouse tables.

Execution times reflect observed development runs
and are not formal performance benchmarks.

## Automated Testing

44 automated tests cover:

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

| Test Suite | Tests |
|---|---:|
| Synthetic data generation | 5 |
| Payment validation | 6 |
| Event validation | 8 |
| Python ingestion | 12 |
| BigQuery integration logic | 13 |
| **Total** | **44** |

Latest verified result:

```text
Ran 44 tests in 0.779s

OK
```

BigQuery unit tests use mock objects and temporary
local files. Running the automated test suite does
not require Google Cloud authentication.

Actual BigQuery integration was verified separately
through successful cloud load jobs and warehouse
record count checks.

## Repository Structure

```text
commerceflow-analytics/
|-- .github/
|   `-- workflows/
|-- dags/
|-- dashboards/
|-- data/
|-- dbt/
|-- docker/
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
|   `-- test_bigquery.py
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

Latest verified result: 44 passing tests.

## Google BigQuery Setup

The following steps are required only when running
the cloud warehouse components.

### 1. Create a Google Cloud project

Open the Google Cloud Console:

https://console.cloud.google.com/bigquery

Create a Google Cloud project and access
BigQuery using the sandbox environment.

This implementation was developed using:

- Project ID: commerceflow-analytics
- Location: US

Users reproducing the project should use their own
Google Cloud project ID.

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

Application Default Credentials allow the Python
client to authenticate without hardcoded credentials.

Authentication files must remain outside the repository.

### 5. Configure the warehouse connection

The current development configuration is defined in:

```text
src/create_bigquery_tables.py
```

Update PROJECT_ID, DATASET_ID, and LOCATION if using
a different Google Cloud environment.

The loader imports these shared configuration values.

Environment-based configuration is planned as part
of future deployment improvements.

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

Warning: The loader uses full-refresh loading and
replaces the contents of the configured raw tables.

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

## Security and Cost Management

- Synthetic data only
- No hardcoded passwords or access tokens
- Application Default Credentials for authentication
- Credentials stored outside the Git repository
- Generated source CSV files excluded from Git
- BigQuery sandbox used for development
- No additional paid cloud services required by the
  current implementation
- Batch loading instead of streaming ingestion
- Metadata-based warehouse row count verification

The project targets a zero-cost development environment.

### BigQuery Sandbox Limitations

The sandbox has usage quotas and feature restrictions,
including automatic table expiration after 60 days.

Streaming ingestion and DML statements such as MERGE
are not supported in the sandbox.

The current implementation uses full-refresh batch
loading to accommodate these restrictions.

Future incremental processing and dimensional modeling
will be evaluated against sandbox capabilities before
introducing additional cloud services.

Official sandbox documentation:

https://cloud.google.com/bigquery/docs/sandbox

## Data Model

Source dataset definitions, primary keys,
foreign keys, and event business rules are
documented in [docs/data_model.md](docs/data_model.md).

## Implementation Roadmap

- [x] Project foundation
- [x] Source data modeling
- [x] Synthetic data generation
- [x] Automated source data validation
- [x] Python CSV ingestion
- [x] Schema and data type validation
- [x] Configurable batch processing
- [x] Logging and error handling
- [x] Execution metadata logging
- [x] Automated ingestion tests
- [x] Google BigQuery integration
- [x] Secure cloud authentication
- [x] Automated warehouse table creation
- [x] Full-refresh warehouse loading
- [x] Warehouse record count verification
- [x] Repeatable warehouse loading verification
- [x] Automated BigQuery unit tests
- [ ] Apache Airflow orchestration
- [ ] Scheduled pipeline execution
- [ ] Incremental warehouse loading
- [ ] Persistent pipeline execution metadata
- [ ] dbt staging and intermediate models
- [ ] Dimensional and star-schema modeling
- [ ] Slowly Changing Dimensions
- [ ] Warehouse data quality tests
- [ ] Source freshness and data lineage
- [ ] Analytics marts
- [ ] Power BI dashboard
- [ ] Dockerized pipeline environment
- [ ] Environment-based configuration
- [ ] GitHub Actions CI/CD

## Planned Analytics

- Revenue and sales performance
- Customer retention
- Customer cohort analysis
- Conversion funnel analysis
- Customer lifetime value
- Product performance
- Payment and refund analysis

## Current Status

The synthetic data generation, local Python ingestion,
and BigQuery raw warehouse components are implemented
and tested.

The warehouse contains 33,006 validated synthetic
records across six raw tables and 50 schema columns.

Repeated full-refresh loads have been verified to
preserve the expected warehouse record counts.

All 44 automated tests pass.

Execution metadata is currently captured through logs.

The next development phase introduces Apache Airflow
for automated workflow orchestration, scheduling,
dependency management, and pipeline execution.
