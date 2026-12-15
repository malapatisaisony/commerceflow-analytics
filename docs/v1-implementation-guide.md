# CommerceFlow Analytics V1 - Implementation Guide

Historical documentation for [V1 (`c099c63`)](https://github.com/malapatisaisony/commerceflow-analytics/tree/c099c63). This guide preserves the original implementation details, results and setup instructions; run commands against the V1 revision when reproducing those results. The original roadmap used the term CI/CD, but the implementation performs CI only.

[![CommerceFlow CI](https://github.com/malapatisaisony/commerceflow-analytics/actions/workflows/ci.yml/badge.svg)](https://github.com/malapatisaisony/commerceflow-analytics/actions/workflows/ci.yml)

A production-style data engineering portfolio project using Python, Google BigQuery, Apache Airflow, dbt and Docker.

CommerceFlow simulates an e-commerce platform, from validated source ingestion to dimensional analytics and an incremental customer-history pilot.

## Project Highlights

| Metric | Verified Result |
|---|---:|
| Synthetic baseline records | 33,006 |
| Raw BigQuery tables | 6 |
| Source schema fields | 50 |
| dbt transformation models | 22 |
| Staging and intermediate views | 10 |
| Physical transformation tables | 12 |
| Business analytics marts | 5 |
| Incremental customer history records | 1,015 |
| Current customers in incremental pilot | 1,010 |
| Historical customer versions | 5 |
| Airflow DAGs | 2 |
| Total Airflow tasks | 9 |
| Python automated tests | 69 |
| Airflow automated tests | 16 |
| dbt data quality tests | 145 |
| Power BI report pages | 5 |
| DAX measures | 43 |
| Power BI visual elements | 63 |
| DAX baseline validation checks | 43 |
| Total verified tests and validation checks | 273 |
| Integrated dbt build | 167/167 passed |

Development uses BigQuery Sandbox and local Docker infrastructure, targeting zero paid cloud infrastructure.

Power BI dashboards and GitHub Actions continuous integration are implemented and verified.

## Architecture

```mermaid
flowchart TD
    A[Synthetic CSV Sources] --> B[Python Schema Validation]
    B --> C[BigQuery Full-Refresh Batch Loader]
    C --> D[Six Raw Tables]
    D --> E[Six Staging Views]
    E --> F[Four Intermediate Views]
    E --> G[Three Dimensions and Four Facts]
    F --> G
    G --> H[Five Analytics Marts]
    H --> I[Power BI Analytics]
    G --> I
    J[Daily Airflow DAG] -. Orchestrates .-> A
    J -. Orchestrates .-> C
    J -. dbt build .-> E
    A --> K[Immutable Customer Change Batch]
    K --> L[Change Detection and SQLite Metadata]
    L --> M[BigQuery Append-Only Customer History]
    M --> N[SCD Type 2 View]
    N --> O[Current Customer View]
    P[Manual Incremental Airflow DAG] -. Orchestrates .-> K
    P -. Orchestrates .-> L
    P -. Verifies .-> N
```

The full-refresh analytics pipeline and incremental customer pilot are intentionally separate.

The incremental customer history does not currently feed the existing dbt fact tables, dimensions or analytics marts.

The architecture diagram is simplified. Actual dbt model dependencies are available through the generated lineage documentation.

## Technology Stack

| Technology | Purpose |
|---|---|
| Python 3.11 | Data generation and ingestion |
| Faker | Reproducible synthetic data |
| SQL | Warehouse transformations |
| Google BigQuery | Cloud data warehouse |
| Google Cloud CLI | Cloud configuration |
| Application Default Credentials | Local cloud authentication |
| Apache Airflow 3.4.0 | Workflow orchestration |
| dbt Core 1.12.8 | Analytics engineering and testing |
| dbt BigQuery 1.12.5 | BigQuery adapter |
| Docker | Containerized execution |
| Docker Compose | Local infrastructure management |
| SQLite | Airflow and incremental ingestion metadata |
| unittest | Python and Airflow automated testing |
| Git and GitHub | Version control |

### Analytics and Automation

- Power BI Desktop
- DAX
- GitHub Actions continuous integration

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

The behavioral event dataset contains 5,000 customer sessions supporting conversion funnel and customer engagement analysis.

All records are synthetic and reproducible.

Detailed source schemas and business rules are documented in [docs/data_model.md](data_model.md).

## Implemented Features

### Synthetic Data Generation

- Reproducible generation using fixed random seeds.
- Relational customer, product, order and order item datasets.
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
- Structured execution logs.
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
- Decimal, date, timestamp, boolean and null serialization.
- BigQuery batch load jobs.
- Strict loading with zero tolerated malformed records.
- Full-refresh loading using WRITE_TRUNCATE.
- Load job completion and output row count validation.
- Independent warehouse record count verification.
- Repeatable loading without accumulating duplicate records.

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

### Apache Airflow Orchestration

- Custom Airflow Docker image.
- Two independent Airflow DAGs.
- Six-task full-refresh analytics pipeline.
- Three-task incremental customer pipeline.
- Daily cron-based full-refresh scheduling.
- Manual incremental execution.
- Configurable retry policies.
- Persistent local orchestration metadata.
- Isolated dbt Python environment.
- Read-only DAG, source code and dbt project mounts.
- Secure Google ADC credential mount.
- Automated dbt transformations and data quality testing.
- Failure propagation through subprocess exit codes.
- Verified integrated execution of both DAGs.

### Incremental ELT

- Immutable incremental customer batches.
- Deterministic source change generation.
- SHA-256 batch checksums.
- Primary-key-based change detection.
- Timestamp-based version comparison.
- Watermark-based processing state.
- Late-arriving record classification.
- Duplicate and conflicting record detection.
- Persistent SQLite execution metadata.
- Transactional watermark advancement.
- BigQuery append-only loading.
- Deterministic BigQuery load job identifiers.
- Existing job recovery.
- Job-level and record-level replay protection.
- Exact warehouse content reconciliation.
- View-based Slowly Changing Dimension Type 2.
- Current-state customer views.
- Dedicated incremental Airflow orchestration.

## BigQuery Warehouse

### Development Configuration

| Configuration | Value |
|---|---|
| Google Cloud project | commerceflow-analytics |
| Raw dataset | commerceflow_raw |
| Analytics dataset | commerceflow_analytics |
| Incremental dataset | commerceflow_incremental |
| Experimental dataset | commerceflow_incremental_lab |
| Location | US |
| Development environment | BigQuery Sandbox |
| Main loading strategy | Full-refresh batch loading |
| Incremental loading strategy | Append-only customer versions |
| Raw tables | 6 |
| Verified baseline source records | 33,006 |

Users reproducing the project should configure their own Google Cloud project ID.

The experimental dataset was used to verify append loading and job-level idempotency. It is not required for normal pipeline execution.

### Full-Refresh Warehouse Loading Workflow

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

Individual BigQuery table load jobs are atomic. However, the complete six-table loading workflow is not a single atomic transaction.

### Verified Loading Results

| Metric | First Run | Second Run |
|---|---:|---:|
| Datasets loaded | 6 | 6 |
| Records loaded | 33,006 | 33,006 |
| Successful load jobs | 6 | 6 |
| Failed load jobs | 0 | 0 |
| Approximate duration | 25 seconds | 23 seconds |

Repeated full-refresh loading preserved the expected warehouse record counts.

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
| int_orders_enriched | Order | Combine order, item and payment measures |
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

The original dbt customer and product dimensions represent current baseline attributes.

Historical customer versions are maintained separately in the incremental customer pilot.

## Business Analytics Marts

| Model | Grain | Verified Records |
|---|---|---:|
| mart_daily_sales | Calendar date | 1,333 |
| mart_product_performance | Product | 20 |
| mart_customer_analytics | Customer | 1,000 |
| mart_payment_performance | Payment date and method | 2,093 |
| mart_conversion_funnel | Session date, device and traffic source | 3,629 |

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
- Successful, failed, pending and refund transactions.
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

The following results were calculated from the synthetic baseline development dataset.

The incremental customer pilot does not change these baseline metrics.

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

Overall session conversion rate: **40.02%**.

### Metric Definitions

- Historical purchases include orders that were subsequently refunded.
- Order refund rate uses refunded orders divided by historical purchases.
- Cancellation rate uses all orders.
- Average order value uses historical purchase order amounts and purchase counts.
- Payment success rate uses successful and failed payment attempts as its denominator.
- Pending and refund transactions are excluded from resolved payment attempts.
- Cash collections are attributed to actual payment transaction dates in payment reporting.
- Merchandise sales exclude taxes and shipping charges.
- Refund amounts are stored as positive deductions in analytical financial measures.
- Historical customer value is cumulative net collected payments rather than predicted CLV.
- Conversion rates are calculated using session counts rather than individual event counts.
- Cart and checkout abandonment can overlap.
- Ratios must be recalculated from underlying measures when changing reporting grain.
- Distinct customer and order counts are not additive across arbitrary reporting groups.
- Product and customer marts represent the full available baseline history.
- Date-filtered product and customer analysis should use the appropriate fact tables.

All business metrics are illustrative results from synthetic data, not actual commercial performance.

## Incremental ELT: Customer History Pilot

The incremental customer pipeline demonstrates how new and changed records can be loaded without replacing existing historical data.

BigQuery Sandbox does not support DML operations such as MERGE, UPDATE and DELETE.

The implementation therefore uses append-only customer versions, deterministic batch identifiers and logical SQL views.

### Verified BigQuery Append Experiment

| Operation | Expected Records | Actual Records |
|---|---:|---:|
| Initial load | 3 | 3 |
| Append second batch | 5 | 5 |
| Retry second batch using the same job ID | 5 | 5 |

The experiment confirmed that batch append loading and job-level idempotency work in the development environment.

### Incremental Architecture

```mermaid
flowchart TD
    A[Validated Baseline Customers] --> B[WRITE_EMPTY Bootstrap]
    B --> C[customers_history]
    D[Immutable Incremental CSV Batch] --> E[Primary Key and Timestamp Comparison]
    E --> F[Register PENDING Batch in SQLite]
    F --> G[WRITE_APPEND with Deterministic Job ID]
    G --> C
    C --> H[Exact Warehouse Content Reconciliation]
    H --> I[Atomic SUCCESS and Watermark Commit]
    C --> J[dim_customers_scd2]
    J --> K[customers_current]
```

### Incremental Modules

| Module | Responsibility |
|---|---|
| generate_incremental_data.py | Generate immutable customer change batches |
| incremental_processing.py | Detect inserts, updates, unchanged and stale records |
| incremental_metadata.py | Persist execution metadata and watermarks |
| create_incremental_warehouse.py | Initialize and verify the baseline history table |
| load_incremental_bigquery.py | Execute append loading and reconcile warehouse contents |
| create_incremental_views.py | Create and verify SCD2 and current-state views |

### Incremental Source Generation

The customer change batch contains:

| Record Type | Count |
|---|---:|
| Baseline customers | 1,000 |
| New customers | 10 |
| Updated customers | 5 |
| Incremental records | 15 |
| Final historical records | 1,015 |
| Final unique customers | 1,010 |

Generated batch location:

```text
data/incremental/batch_001/customers.csv
```

The generator uses fixed synthetic timestamps for reproducibility.

Each batch is identified using a batch ID and SHA-256 checksum.

Repeated generation produces identical contents and an identical checksum.

An existing batch cannot be overwritten with different contents.

### Change Detection

The change detector compares primary keys and per-record timestamps.

| Incoming Record | Classification |
|---|---|
| Primary key does not exist | INSERT |
| Existing key with newer timestamp | UPDATE |
| Existing key with identical timestamp and contents | UNCHANGED |
| Existing key with older timestamp | STALE |
| Existing key and timestamp with different contents | CONFLICT |

Conflicting record versions raise an exception.

Duplicate incoming primary keys are rejected.

New records and newer per-customer versions below the global watermark can be accepted by the local change detector.

The global watermark never moves backward.

This behavior is verified through local tests. Generalized late-arriving warehouse backfill is not yet implemented.

### Watermark Management

A watermark represents the latest successfully processed source timestamp.

| Watermark | Verified Value |
|---|---|
| Baseline watermark | 2026-11-21 00:14:40 UTC |
| Committed incremental watermark | 2026-12-01 13:05:00 UTC |

The watermark advances only after successful BigQuery job completion and warehouse reconciliation.

Replaying a completed batch preserves the committed watermark.

### Persistent Execution Metadata

The incremental pipeline uses a separate SQLite database:

```text
data/incremental/metadata.sqlite3
```

This database is independent of the Airflow metadata database.

#### Dataset State Table

```text
dataset_state
```

| Column | Responsibility |
|---|---|
| target_id | Destination warehouse identity |
| watermark | Latest committed timestamp |
| updated_at | State modification timestamp |

#### Ingestion Batches Table

```text
ingestion_batches
```

| Column | Responsibility |
|---|---|
| target_id | Destination warehouse identity |
| batch_id | Incremental batch identifier |
| checksum | Batch content fingerprint |
| job_id | BigQuery load job identifier |
| status | PENDING or SUCCESS |
| record_count | Expected incremental record count |
| previous_watermark | Watermark before processing |
| candidate_watermark | Proposed new watermark |
| started_at | Batch registration timestamp |
| completed_at | Successful completion timestamp |

Metadata features include:

- Composite primary keys.
- Unique job identifiers.
- Parameterized SQL.
- Transactional state changes.
- Foreign key enforcement.
- One pending batch per target through a partial unique index.
- Persistent state across process restarts.
- Duplicate registration protection.
- Watermark rollback on unsuccessful metadata transactions.

Batch completion and watermark advancement occur within a single SQLite transaction.

### Incremental Load Strategy

The baseline history table is initialized using:

```text
WRITE_EMPTY
```

Incremental records are loaded using:

```text
WRITE_APPEND
```

The baseline initialization protects existing records against accidental replacement.

The incremental loader does not truncate the customer history table.

Deterministic BigQuery load job identifiers incorporate:

- Destination table identity.
- Table creation timestamp.
- Incremental batch identifier.
- Source checksum.
- Serialized batch payload.

Including the table creation timestamp distinguishes a recreated table from an older expired table.

### Idempotency and Failure Handling

The incremental loader verifies:

- BigQuery job type.
- Job identifier.
- Destination table.
- Write disposition.
- Output row count.
- Warehouse history contents.
- Historical version uniqueness.
- Persistent batch status.
- Committed watermark.

| Failure or Replay Scenario | Implemented Behavior |
|---|---|
| Batch already completed | Skip upload and reconcile warehouse |
| Existing BigQuery job | Retrieve and verify the existing job |
| Duplicate job submission | Recover the existing load job |
| Incorrect job output count | Reject completion |
| Warehouse content mismatch | Stop processing |
| Conflicting batch checksum | Reject registration |
| Pending load not confirmed | Preserve watermark |
| Missing metadata for loaded batch | Stop for reconciliation |
| Unexpected history state | Stop without uploading |

SQLite and BigQuery do not share a distributed atomic transaction.

The implementation uses persistent pending state, deterministic job identifiers and warehouse reconciliation to support recovery.

A real interrupted cloud load has not yet been demonstrated. Recovery scenarios are covered through mocked tests where applicable.

Terminally failed BigQuery jobs may require manual recovery.

## Slowly Changing Dimension Type 2

The incremental warehouse preserves observed customer versions instead of overwriting historical attributes.

### Incremental Warehouse Objects

| Object | Type | Grain | Verified Records |
|---|---|---|---:|
| customers_history | Table | Customer ID and version timestamp | 1,015 |
| dim_customers_scd2 | Logical view | Customer version | 1,015 |
| customers_current | Logical view | Customer | 1,010 |

These objects are located in:

```text
commerceflow-analytics.commerceflow_incremental
```

### Customer History Schema

| Column | BigQuery Type |
|---|---|
| customer_id | STRING |
| first_name | STRING |
| last_name | STRING |
| email | STRING |
| signup_date | DATE |
| country | STRING |
| state | STRING |
| customer_segment | STRING |
| updated_at | TIMESTAMP |
| batch_id | STRING |

The historical record grain is one row per customer per observed version timestamp.

### SCD Type 2 Architecture

```mermaid
flowchart TD
    A[customers_history] --> B[dim_customers_scd2]
    B --> C[customers_current]
    B --> D[Historical Point-in-Time Analysis]
```

The SCD Type 2 view derives historical validity intervals using:

```sql
LEAD(updated_at) OVER (
    PARTITION BY customer_id
    ORDER BY updated_at
) AS valid_to
```

The view exposes:

- valid_from
- valid_to
- is_current

The latest version has a NULL valid_to and is_current set to TRUE.

Historical validity intervals are half-open.

A point-in-time lookup uses:

```sql
valid_from <= target_timestamp
AND (
    valid_to > target_timestamp
    OR valid_to IS NULL
)
```

### Verified Customer History Example

Customer ID: CUST-000001

All timestamps below are UTC.

| Segment | Valid From | Valid To | Current | Batch ID |
|---|---|---|---|---|
| new | 2026-09-20 07:33:32 | 2026-12-01 13:01:00 | False | baseline_000 |
| regular | 2026-12-01 13:01:00 | NULL | True | batch_001 |

Both versions remain available in the warehouse.

The previous version becomes invalid at precisely the timestamp at which the next version begins.

### Verified SCD Type 2 Results

| Metric | Result |
|---|---:|
| Customer history records | 1,015 |
| SCD Type 2 records | 1,015 |
| Current customer versions | 1,010 |
| Historical versions | 5 |
| Duplicate current customers | 0 |
| Duplicate historical versions | 0 |
| Validity interval verification | Passed |
| SCD Type 2 reconciliation | Passed |
| Current customer reconciliation | Passed |

The implementation independently reconstructs expected customer versions in Python and compares them with BigQuery view results.

### Verified Incremental Execution

The initial customer load and subsequent replays were verified on December 7, 2026.

| Metric | Initial Local Load | Local Replay | Airflow Replay |
|---|---:|---:|---:|
| Records uploaded | 15 | 0 | 0 |
| Historical records | 1,015 | 1,015 | 1,015 |
| Unique customers | 1,010 | 1,010 | 1,010 |
| Duplicate historical versions | 0 | 0 | 0 |
| Warehouse reconciliation | Passed | Passed | Passed |
| Metadata status | SUCCESS | SUCCESS | SUCCESS |

The Airflow incremental replay successfully completed all three tasks.

The observed incremental loading task duration was 5.41 seconds.

This timing represents an observed replay execution, not a formal performance benchmark for incremental ingestion.

### Incremental Implementation Scope

The current implementation is a verified customer incremental pilot.

It is deliberately scoped to:

- A baseline of 1,000 customers.
- A deterministic batch named batch_001.
- Ten new customer records.
- Five updated customer records.
- Append-only customer history.
- Persistent local SQLite metadata.
- Current-state and SCD Type 2 logical views.

The implementation is not yet a generalized multi-batch ingestion service.

The following remain future enhancements:

- Arbitrary incremental batches.
- Incremental ingestion for all six datasets.
- Change data capture from operational databases.
- Automated terminal-job recovery.
- Multiple concurrent writers.
- Generalized zero-change batch processing.
- Out-of-order historical backfill.
- Source record deletion handling.
- Incremental dbt model materializations.
- Point-in-time joins between historical customer dimensions and fact tables.
- Source freshness monitoring.

The current incremental loader reads the small history table for exact reconciliation. Incremental writes do not imply incremental reads.

The underlying history is subject to BigQuery Sandbox table expiration and should not be treated as permanent storage.

## Apache Airflow Orchestration

The project contains two independent Airflow DAGs.

| DAG | Schedule | Tasks |
|---|---|---:|
| commerceflow_pipeline | Daily at 16:00 UTC | 6 |
| commerceflow_incremental_pipeline | Manual only | 3 |

### Full-Refresh DAG

```mermaid
flowchart TD
    A[generate_source_data] --> B[validate_source_data]
    B --> C[create_warehouse_tables]
    C --> D[load_warehouse]
    D --> E[verify_warehouse]
    E --> F[build_dbt_models]
```

| Task | Responsibility |
|---|---|
| generate_source_data | Generate six synthetic source datasets |
| validate_source_data | Validate source records and schemas |
| create_warehouse_tables | Create or verify raw BigQuery tables |
| load_warehouse | Execute validated full-refresh batch loading |
| verify_warehouse | Reconcile source and warehouse row counts |
| build_dbt_models | Build dbt models and execute data quality tests |

### Incremental DAG

```mermaid
flowchart TD
    A[generate_customer_changes] --> B[load_customer_changes]
    B --> C[verify_customer_history]
```

| Task | Responsibility |
|---|---|
| generate_customer_changes | Generate and validate the immutable change batch |
| load_customer_changes | Load or replay incremental records and commit metadata |
| verify_customer_history | Create and reconcile SCD2 and current-state views |

The incremental DAG assumes the baseline history table has already been initialized.

The DAG is manually triggered because the current implementation processes a fixed customer change batch.

It does not automatically recreate an expired or missing history table.

### Execution Configuration

| Configuration | Value |
|---|---|
| Airflow version | 3.4.0 |
| Full-refresh schedule | 0 16 * * * |
| Full-refresh timezone | UTC |
| Incremental schedule | None |
| Catchup | Disabled |
| Maximum active runs | 1 per DAG |
| Task retries | 2 |
| Retry delay | 1 minute |
| Metadata database | SQLite |
| Local UI | http://localhost:8081 |

The daily schedule corresponds to 11:00 AM EST or 12:00 PM EDT in New York.

Docker and Airflow must remain running for scheduled execution.

Both DAGs access shared baseline source files. Avoid executing them concurrently.

The max_active_runs setting applies to each individual DAG and does not provide a cross-DAG execution lock.

### Docker Architecture

```mermaid
flowchart TD
    A[Windows Host] --> B[Docker Compose]
    B --> C[Custom Airflow Container]
    C --> D[Airflow Scheduler and API Server]
    C --> E[Airflow Python Environment]
    C --> F[Isolated dbt Environment]
    D --> G[Full-Refresh DAG]
    D --> H[Incremental DAG]
    G --> E
    G --> F
    H --> E
    E --> I[BigQuery Raw and Incremental Datasets]
    F --> J[BigQuery Analytics Dataset]
    K[Persistent Airflow Volume] --> C
    L[Shared Data and Ingestion Metadata] --> E
    M[Local ADC Credentials] -. Read-only Mount .-> C
```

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

The source code and DAG directories are mounted read-only.

The shared data directory stores generated CSV files and persistent incremental SQLite metadata.

### Verified Full-Refresh Execution

The integrated Airflow pipeline successfully executed its dbt transformation task on December 7, 2026.

| Metric | Result |
|---|---:|
| Successful full-refresh tasks | 6/6 |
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

### Verified Incremental Airflow Execution

| Metric | Result |
|---|---:|
| Successful incremental tasks | 3/3 |
| Failed tasks | 0 |
| Additional records uploaded | 0 |
| Historical customer records | 1,015 |
| Unique customers | 1,010 |
| Duplicate historical versions | 0 |
| Warehouse reconciliation | Passed |
| Batch status | SUCCESS |
| Incremental loading task duration | 5.41 seconds |

Verified Airflow replay output:

```text
Batch status: SUCCESS
Batch already completed. Skipping BigQuery upload.

Historical records: 1,015
Unique customers: 1,010
Incremental records: 15
Duplicate historical versions: 0
Warehouse reconciliation: PASSED
Records uploaded this run: 0

Incremental replay completed successfully.
```

The Airflow execution verified that the containerized loader accesses the same persistent incremental metadata as the local Python environment.

## Automated Testing

### Test Summary

| Test Suite | Passed |
|---|---:|
| Synthetic data generation | 5 |
| Payment validation | 6 |
| Event validation | 8 |
| Python ingestion | 12 |
| BigQuery integration logic | 13 |
| Incremental source generation | 3 |
| Incremental change detection | 7 |
| Incremental SQLite metadata | 7 |
| Incremental BigQuery logic | 6 |
| SCD Type 2 modeling | 2 |
| Original Airflow DAG | 8 |
| Incremental Airflow DAG | 8 |
| dbt source tests | 12 |
| dbt staging tests | 38 |
| dbt intermediate tests | 18 |
| dbt dimensional tests | 42 |
| dbt analytics tests | 35 |
| **Total** | **230** |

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

### Incremental Testing Coverage

- Deterministic new customer generation.
- Historical customer update generation.
- Batch immutability.
- Insert and update classification.
- Replay detection.
- Late-arriving record acceptance.
- Stale version rejection.
- Conflicting version rejection.
- Duplicate primary key rejection.
- Persistent metadata recovery.
- Atomic watermark advancement.
- Incorrect row count rejection.
- Conflicting checksum rejection.
- Duplicate pending batch prevention.
- Backward watermark prevention.
- Duplicate historical version detection.
- Existing BigQuery job recovery.
- Duplicate job conflict recovery.
- Failed job error propagation.
- Historical validity interval verification.
- One current version per customer.

### Airflow Testing Coverage

- DAG discovery and parsing.
- Expected task structures.
- Sequential task dependencies.
- Schedule configuration.
- Retry configuration.
- Correct Python execution commands.
- dbt execution command.
- Subprocess failure propagation.

The Airflow tests use mocked subprocess execution to validate task behavior without triggering actual cloud loads.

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

All five business marts have dedicated reconciliation tests:

- analytics_daily_sales_reconciliation
- analytics_product_reconciliation
- analytics_customer_reconciliation
- analytics_payment_reconciliation
- analytics_funnel_reconciliation

Expected measures are independently recalculated from underlying warehouse tables and compared at the relevant reporting grain.

Bidirectional EXCEPT DISTINCT comparisons detect missing, unexpected and incorrect records.

Separate uniqueness tests detect duplicate records.

### Verified Test Execution Results

Incremental Python tests:

```text
Ran 25 tests in 0.536s

OK
```

Full local Python regression:

```text
Ran 77 tests in 2.648s

OK (skipped=8)
```

This regression execution occurred before the incremental Airflow test file was added.

The result represents 69 passing Python tests and eight skipped Airflow tests.

Incremental Airflow tests:

```text
Ran 8 tests in 5.261s

OK
```

Original Airflow regression tests:

```text
Ran 8 tests in 2.824s

OK
```

dbt build:

```text
PASS=167 WARN=0 ERROR=0 SKIP=0 TOTAL=167
```

The 230-test total represents verified results across separate Python, Docker and dbt executions.

It does not represent 230 tests executed in a single command.

BigQuery unit tests use mock objects and temporary files. Actual cloud execution was verified separately through successful warehouse loading and reconciliation.

## Repository Structure

```text
commerceflow-analytics/
|-- .github/
|   `-- workflows/
|       `-- ci.yml
|-- dags/
|   |-- commerceflow_pipeline.py
|   `-- commerceflow_incremental_pipeline.py
|-- dashboards/
|   `-- powerbi/
|       |-- CommerceFlow_Analytics.pbip
|       |-- CommerceFlow_Analytics.Report/
|       |-- CommerceFlow_Analytics.SemanticModel/
|       `-- validation/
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
|   |-- load_bigquery.py
|   |-- generate_incremental_data.py
|   |-- incremental_processing.py
|   |-- incremental_metadata.py
|   |-- create_incremental_warehouse.py
|   |-- load_incremental_bigquery.py
|   `-- create_incremental_views.py
|-- tests/
|   |-- test_generated_data.py
|   |-- test_payments.py
|   |-- test_events.py
|   |-- test_ingestion.py
|   |-- test_bigquery.py
|   |-- test_airflow_dag.py
|   |-- test_incremental.py
|   `-- test_incremental_airflow_dag.py
|-- docker-compose.yml
|-- requirements.txt
|-- requirements-dbt.txt
|-- .gitignore
`-- README.md
```

Local credentials, virtual environments, generated datasets, persistent ingestion metadata and dbt execution artifacts are excluded from version control.

## Getting Started

The following instructions use Windows and PowerShell.

### Prerequisites

- Python 3.11
- Git
- Docker Desktop with Linux containers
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
.\.venv\Scripts\python.exe src/generate_data.py
.\.venv\Scripts\python.exe src/generate_payments.py
.\.venv\Scripts\python.exe src/generate_events.py
```

### 4. Validate Source Data

```powershell
.\.venv\Scripts\python.exe -m src.run_ingestion --batch-size 1000
```

Expected results:

- Six datasets validated.
- 33,006 source records processed.
- 36 batches processed.

### 5. Execute Python Tests

```powershell
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
```

The current test suite should discover 85 tests.

When Airflow is not installed locally, the expected result is 69 passing Python tests and 16 skipped Airflow tests.

Run the Airflow tests separately inside Docker.

Offline Python unit tests do not require actual BigQuery authentication or cloud uploads.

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

The incremental initialization module automatically creates:

```text
commerceflow_incremental
```

### 3. Configure Google Cloud Authentication

Install Google Cloud CLI:

https://cloud.google.com/sdk/docs/install

Run:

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

Configure PROJECT_ID, DATASET_ID and LOCATION as required.

The incremental modules reuse the shared project and location configuration while using a separate incremental dataset.

Keep the source and analytics dataset configuration consistent.

Environment-based configuration is planned as a future improvement.

### 5. Create Raw Tables

```powershell
.\.venv\Scripts\python.exe -m src.create_bigquery_tables
```

Expected results:

```text
Total tables: 6
Total columns: 50
```

### 6. Load Source Data

```powershell
.\.venv\Scripts\python.exe -m src.load_bigquery
```

Expected result:

```text
event=warehouse_load_completed status=success datasets=6 records=33006
```

The full-refresh loader replaces the contents of the configured raw tables using WRITE_TRUNCATE.

Always use a dedicated development dataset.

## Local dbt Setup

### 1. Create an Isolated Environment

```powershell
python -m venv .venv-dbt
.\.venv-dbt\Scripts\python.exe -m pip install -r requirements-dbt.txt
.\.venv-dbt\Scripts\python.exe -m pip check
.\.venv-dbt\Scripts\Activate.ps1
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

The maximum bytes billed setting limits individual queries. It does not guarantee zero aggregate cloud usage.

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

## Local Incremental Pipeline Setup

Complete baseline source data generation and BigQuery authentication before running the incremental modules.

Use the original Python environment for incremental processing.

Do not execute the standalone incremental pipeline concurrently with either Airflow DAG.

### 1. Generate Incremental Data

```powershell
.\.venv\Scripts\python.exe -m src.generate_incremental_data
```

Expected result:

```text
Baseline customers: 1,000
New customers: 10
Updated customers: 5
Incremental records: 15
Expected historical records: 1,015
Expected unique customers: 1,010
```

### 2. Verify Change Detection

```powershell
.\.venv\Scripts\python.exe -m src.incremental_processing
```

Expected results:

```text
First processing attempt:
Inserts: 10
Updates: 5
Records to load: 15

Second processing attempt:
Inserts: 0
Updates: 0
Unchanged: 15
Records to load: 0
```

This module demonstrates local change detection without writing to BigQuery.

### 3. Verify Persistent Metadata Logic

```powershell
.\.venv\Scripts\python.exe -m src.incremental_metadata
```

Expected result:

```text
All incremental metadata checks passed.
```

The metadata demonstration uses a temporary SQLite database rather than the actual warehouse ingestion state.

### 4. Initialize the Customer History Warehouse

```powershell
.\.venv\Scripts\python.exe -m src.create_incremental_warehouse
```

Expected result:

```text
Historical records: 1,000
Unique customers: 1,000
Baseline batch: baseline_000
Source-to-warehouse comparison: PASSED
Duplicate customer IDs: 0
```

Only run initialization for a new or baseline-only history table.

Do not rerun this module after loading incremental changes. Its verification intentionally rejects a non-baseline history state.

### 5. Execute Incremental BigQuery Loading

```powershell
.\.venv\Scripts\python.exe -m src.load_incremental_bigquery
```

Expected first execution:

```text
Batch status: PENDING
Records loaded: 15

Historical records: 1,015
Unique customers: 1,010
Duplicate historical versions: 0
Warehouse reconciliation: PASSED

Batch status: SUCCESS
Committed watermark: 2026-12-01 13:05:00+00:00
```

### 6. Create SCD Type 2 Views

```powershell
.\.venv\Scripts\python.exe -m src.create_incremental_views
```

Expected results:

```text
Source history records: 1,015
SCD Type 2 records: 1,015
Current versions: 1,010
Historical versions: 5
Duplicate current customers: 0
Duplicate historical versions: 0

All incremental view checks passed.
```

### 7. Verify Incremental Replay

Run the loader again:

```powershell
.\.venv\Scripts\python.exe -m src.load_incremental_bigquery
```

Expected result:

```text
Batch status: SUCCESS
Batch already completed. Skipping BigQuery upload.
Records uploaded this run: 0
Incremental replay completed successfully.
```

Reverify the views:

```powershell
.\.venv\Scripts\python.exe -m src.create_incremental_views
```

The warehouse should still contain 1,015 historical records and 1,010 unique customers.

Preserve the original baseline CSV, immutable incremental batch and SQLite metadata across executions.

Do not delete or reset the SQLite metadata as a retry mechanism.

A recreated history table has a new identity and must be reconciled carefully before reinitialization.

### 8. Execute Incremental Unit Tests

```powershell
.\.venv\Scripts\python.exe -m unittest discover -s tests -p "test_incremental.py" -v
```

Expected result:

```text
Ran 25 tests

OK
```

## Docker and Airflow Setup

Complete BigQuery authentication and dbt profile configuration before starting Airflow.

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

The custom image installs ingestion and dbt dependencies in isolated Python environments.

Dependency compatibility is verified using pip check.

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

Username:

```text
admin
```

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

Expected DAGs:

```text
commerceflow_pipeline
commerceflow_incremental_pipeline
```

Check for import errors:

```powershell
docker compose exec -T airflow airflow dags list-import-errors
```

Expected result:

```text
No data found
```

A Graphviz warning may appear in the slim Airflow image without preventing DAG execution.

### 9. Run Airflow Tests

Original pipeline tests:

```powershell
Get-Content -Raw tests\test_airflow_dag.py | docker compose exec -T airflow python -
```

Incremental pipeline tests:

```powershell
Get-Content -Raw tests\test_incremental_airflow_dag.py | docker compose exec -T airflow python -
```

Expected result for each suite:

```text
Ran 8 tests

OK
```

### 10. Execute the Full-Refresh Pipeline

Open the Airflow UI.

Enable:

```text
commerceflow_pipeline
```

Trigger a single DAG run.

Inspect all six tasks and their logs.

The final dbt task should build 22 models and execute 145 data quality tests.

### 11. Execute the Incremental Pipeline

Complete the local incremental history bootstrap before triggering the incremental DAG.

Verify that the incremental source files are accessible inside Docker:

```powershell
docker compose exec -T airflow ls /opt/commerceflow/data/incremental
```

If the incremental batch has already completed locally, verify that the shared metadata database is accessible:

```powershell
docker compose exec -T airflow ls -l /opt/commerceflow/data/incremental/metadata.sqlite3
```

Ensure the full-refresh pipeline is idle and will not overlap the incremental run.

Enable:

```text
commerceflow_incremental_pipeline
```

Trigger a single DAG run.

Inspect all three tasks and their logs.

If batch_001 has already completed, the expected execution is a replay with zero additional uploads.

### 12. Monitor the Environment

```powershell
docker compose ps
docker compose logs --tail 100 airflow
docker stats --no-stream commerceflow-airflow
```

Review logs privately before sharing them.

### 13. Stop Airflow

When no pipeline tasks are running:

```powershell
docker compose stop
```

Restart using:

```powershell
docker compose up -d
```

The named airflow_home volume preserves local Airflow metadata and logs.

The shared data directory preserves generated source files and persistent incremental metadata.

Do not use docker compose down -v unless intentionally deleting persisted Airflow state.

## dbt Documentation and Data Lineage

Activate the isolated dbt environment:

```powershell
.\.venv-dbt\Scripts\Activate.ps1
```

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
- Model descriptions where defined.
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

Generated artifacts remain excluded from Git and can be recreated using the provided commands.

Stop the documentation server using Ctrl+C.

## Scheduling and Failure Handling

Both Airflow DAGs execute tasks sequentially and allow one active run per DAG.

Python ingestion, incremental ingestion and dbt execution use subprocess calls with check=True.

Unsuccessful commands raise exceptions, allowing Airflow to retry or fail the affected task.

Downstream tasks depend on successful upstream completion.

dbt build executes models and tests in dependency order.

Failed upstream tests can prevent dependent models from building.

The full-refresh architecture does not provide a single atomic transaction across all raw and transformed warehouse tables.

The incremental architecture uses persistent pending metadata, deterministic job identifiers and exact warehouse reconciliation.

SQLite batch completion and watermark advancement are atomic within the local metadata database.

Cross-system atomicity between SQLite and BigQuery is not provided.

Terminally failed cloud jobs, missing metadata or unrecoverable job history may require manual reconciliation.

## Security and Cost Management

- Synthetic data only.
- No hardcoded passwords or access tokens.
- Application Default Credentials for cloud authentication.
- Read-only Google credential mount.
- Credentials stored outside the repository.
- Generated source files excluded from Git.
- Local dbt profiles excluded from Git.
- dbt local user metadata excluded from Git.
- Generated dbt artifacts excluded from Git.
- Incremental SQLite metadata excluded from Git.
- Virtual environments excluded from Git.
- Restricted Docker build context.
- Non-root Airflow container user.
- Read-only transformation source code.
- Localhost-only Airflow interface.
- BigQuery Sandbox development.
- Batch loading instead of streaming ingestion.
- Configured dbt maximum bytes billed per query.
- Isolated Python dependency environments.

The project targets zero-cost development.

Usage remains subject to BigQuery Sandbox quotas and account configuration.

### BigQuery Sandbox Limitations

- Limited storage and query processing quotas.
- Automatic table expiration after 60 days.
- No streaming ingestion.
- DML restrictions, including MERGE, UPDATE and DELETE.
- Incremental strategies must account for sandbox limitations.

The observed incremental customer history table expires on February 5, 2027.

The current implementation does not provide permanent historical storage.

Official documentation:

https://cloud.google.com/bigquery/docs/sandbox

### Airflow Deployment Limitations

The standalone Airflow deployment uses SQLite and local Docker resources.

It is intended for development, learning and portfolio demonstration rather than a production deployment.

A production implementation would require evaluating:

- Production metadata databases and executors.
- Secure deployment authentication.
- Secret management.
- Infrastructure monitoring and alerting.
- High availability.
- Persistent execution metadata.
- Backup and recovery strategies.
- Cross-DAG concurrency controls.
- Operational recovery procedures.

### Warehouse Modeling Limitations

- The primary analytics warehouse uses full-refresh loading.
- The incremental implementation is a separate customer pilot.
- The original dbt dimensions do not consume incremental customer history.
- Product historical version tracking is not implemented.
- Historical customer versions are derived from observed source updates.
- Source freshness monitoring is not yet implemented.
- Historical customer value is not predictive CLV.
- Business metrics are derived from synthetic data.
- Power BI reports use Import mode and require authorized BigQuery access for data refresh.
- Continuous integration is credential-free; automated cloud deployment is outside the current scope.

## Power BI Analytics

The reporting layer connects to BigQuery using Import mode.

### Reporting Model

- Twelve warehouse reporting tables.
- Three dimensions, four facts and five analytics marts.
- Nine active business-model relationships.
- Single-direction dimensional filtering.
- Dedicated calendar dimension.
- 43 DAX measures.
- 63 report visual elements.
- Interactive year filtering.

### Dashboard Pages

| Page | Analytical Purpose |
|---|---|
| Executive Overview | Revenue, orders, customers and refunds |
| Sales and Product Analytics | Sales trends and product performance |
| Customer Analytics | Customer engagement and repeat purchasing |
| Payment Performance | Payment reliability and refunds |
| Conversion Funnel | Session progression and purchase conversion |

### Verified Dashboard Metrics

| Metric | Baseline |
|---|---:|
| Gross collections | $2,705,461.27 |
| Refunds | $666,253.85 |
| Net collections | $2,039,207.42 |
| Purchased orders | 2,001 |
| Purchasing customers | 871 |
| Repeat customers | 593 |
| Payment success rate | 80.17% |
| Session conversion rate | 40.02% |

All metrics represent synthetic business data.

### Dashboard Screenshots

#### Executive Overview

![Executive Overview](screenshots/01_executive_overview.png)

#### Sales and Product Analytics

![Sales and Product Analytics](screenshots/02_sales_product.png)

#### Customer Analytics

![Customer Analytics](screenshots/03_customer_analytics.png)

#### Payment Performance

![Payment Performance](screenshots/04_payment_performance.png)

#### Conversion Funnel

![Conversion Funnel](screenshots/05_conversion_funnel.png)

### Open the Power BI Project

Open [CommerceFlow_Analytics.pbip](../dashboards/powerbi/CommerceFlow_Analytics.pbip)
using Power BI Desktop with Power BI Project support enabled.

Authorize the BigQuery connection and refresh the reporting tables.
The required warehouse models must already exist.

Local data caches and PBIX backup files are excluded from Git.

The [baseline DAX validation query](../dashboards/powerbi/validation/Validate_Baseline.dax)
can be executed using DAX Query View.

Verified baseline result: **43 of 43 checks passed**.

## Continuous Integration

GitHub Actions automatically executes on pushes and pull requests to
main and supports manual execution.

The workflow contains three independent jobs:

| Job | Coverage |
|---|---|
| Python regression tests | Synthetic data generation, ingestion and Python tests |
| Docker, Airflow and dbt | Image build, metadata initialization, 16 DAG tests and offline dbt parsing |
| Power BI and repository validation | JSON definitions, report structure and prohibited cache checks |

All three jobs passed in the
[verified CI execution](https://github.com/malapatisaisony/commerceflow-analytics/actions/runs/48437126203).

The CI workflow does not require Google Cloud credentials or execute
warehouse load jobs.

Live BigQuery execution, 145 dbt data tests and 43 DAX baseline checks
were verified separately.

### Overall Validation Results

| Validation Suite | Passed |
|---|---:|
| Python tests | 69 |
| Airflow DAG tests | 16 |
| dbt data quality tests | 145 |
| DAX baseline checks | 43 |
| **Total** | **273** |

These results represent separate verified executions, not 273 tests
executed within a single CI run.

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

### Phase 7: Incremental ELT Customer Pilot

- [x] Sandbox-compatible incremental strategy
- [x] BigQuery batch append experiment
- [x] Job-level idempotency verification
- [x] Incremental customer source generation
- [x] Immutable batch validation
- [x] SHA-256 checksum generation
- [x] Watermark-based change detection
- [x] Record-level replay protection
- [x] Persistent SQLite metadata
- [x] Transactional watermark management
- [x] Append-only BigQuery customer history
- [x] Deterministic BigQuery job identifiers
- [x] Integrated incremental warehouse loading
- [x] Warehouse content reconciliation
- [x] Slowly Changing Dimension Type 2 views
- [x] Current-state customer views
- [x] 25 incremental Python tests
- [x] Full Python regression testing
- [x] Dedicated incremental Airflow DAG
- [x] Eight incremental Airflow tests
- [x] End-to-end Airflow replay verification
- [x] Incremental implementation documentation

### Phase 8: Power BI Analytics

- [x] Business KPI definitions
- [x] Sales analytics marts
- [x] Product analytics marts
- [x] Customer analytics marts
- [x] Payment analytics marts
- [x] Conversion funnel analytics marts
- [x] Power BI connectivity
- [x] Dimensional reporting model
- [x] DAX measures
- [x] Executive dashboard
- [x] Sales and product dashboard
- [x] Customer analytics dashboard
- [x] Payment performance dashboard
- [x] Conversion funnel dashboard
- [x] Dashboard validation

### Phase 9: CI/CD and Final Documentation

- [x] GitHub Actions CI/CD
- [x] Automated repository checks
- [ ] Generalized environment-based configuration (future enhancement)
- [x] Final architecture documentation
- [x] Reproducibility verification
- [x] Project screenshots
- [x] Final project demonstration

### Future Enhancements

- Generalized multi-batch incremental ingestion.
- Incremental processing across all source datasets.
- Automated terminal-job recovery.
- Source freshness monitoring.
- Incremental dbt materializations.
- Historical customer dimension integration with fact tables.
- Persistent full-refresh ingestion audit metadata.
- Production deployment architecture.

## Current Status

CommerceFlow Analytics implements a full-refresh ELT architecture using Python, BigQuery, Airflow, dbt and Docker.

The baseline system processes 33,006 synthetic records across six source datasets and produces 22 transformation models, including five business analytics marts.

A separate incremental customer pilot implements append-only version history, timestamp-based change detection, persistent SQLite metadata, deterministic BigQuery job identifiers, warehouse reconciliation and Slowly Changing Dimension Type 2 modeling.

The incremental warehouse contains 1,015 historical customer records representing 1,010 unique current customers and five superseded versions.

Both local and Airflow replays have been verified to upload zero additional records.

The project contains two Airflow DAGs with nine total orchestration tasks.

A total of 230 automated tests have been verified across Python, Airflow and dbt.

The integrated full-refresh Airflow dbt task successfully executed 167 resources with zero errors, warnings or skipped resources.

The incremental Airflow DAG successfully executed all three tasks and preserved the existing warehouse history.

Interactive dbt documentation and data lineage are available.

Power BI reporting and continuous integration are implemented. The project includes five interactive report pages, 43 DAX measures and 43 successful baseline validation checks. All three GitHub Actions CI jobs have passed.

## Author

Sai Sony Malapati

MS in Data Science, Stony Brook University

GitHub: https://github.com/malapatisaisony
