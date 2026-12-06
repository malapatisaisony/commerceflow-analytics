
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
    C --> D[BigQuery Raw Layer]
    D --> E[dbt Staging Models]
    E --> F[dbt Intermediate Models]
    F --> G[Dimensional and Analytics Marts]
    G --> H[Power BI Dashboard]
    I[Apache Airflow] -. Orchestration .-> C
    I -. Orchestration .-> E
```

BigQuery, Airflow, dbt, and Power BI are planned
components and have not been implemented yet.

## Technology Stack

### Implemented

- Python 3.11
- Faker
- Python unittest
- Git and GitHub

### Planned

- SQL
- Google BigQuery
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
| Total | 33,006 | |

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

### Automated Testing

31 automated tests cover:

- Primary key uniqueness
- Foreign key relationships
- Order and line item financial calculations
- Payment and refund consistency
- Customer session consistency
- Behavioral event sequences
- Purchase-to-order relationships
- Schema validation
- Data type conversion
- Missing and malformed source data
- Batch processing
- Pipeline failure handling

## Repository Structure

```text
commerceflow-analytics/
├── .github/
│   └── workflows/
├── dags/
├── dashboards/
├── data/
├── dbt/
├── docker/
├── docs/
│   └── data_model.md
├── src/
│   ├── generate_data.py
│   ├── generate_payments.py
│   ├── generate_events.py
│   ├── schemas.py
│   ├── ingestion.py
│   └── run_ingestion.py
├── tests/
│   ├── test_generated_data.py
│   ├── test_payments.py
│   ├── test_events.py
│   └── test_ingestion.py
├── .gitignore
├── README.md
└── requirements.txt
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

### 5. Run the ingestion pipeline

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

Latest verified result: 31 passing tests.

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
- [ ] Google BigQuery integration
- [ ] Apache Airflow orchestration
- [ ] Incremental warehouse loading
- [ ] dbt staging and intermediate models
- [ ] Dimensional and star-schema modeling
- [ ] Slowly Changing Dimensions
- [ ] Warehouse data quality tests
- [ ] Source freshness and data lineage
- [ ] Analytics marts
- [ ] Power BI dashboard
- [ ] Dockerized pipeline environment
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

The synthetic data generation and local Python ingestion
components are implemented and tested.

Execution metadata is currently captured through logs.
Persistent metadata storage and cloud warehouse loading
will be introduced in subsequent phases.
