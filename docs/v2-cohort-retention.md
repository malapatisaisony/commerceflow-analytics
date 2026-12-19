# V2 purchase cohorts, retention and scale validation

The cohort views consume the V2 event-time order fact; original V1 Power BI files and
warehouse objects are not modified. An independent reference computes results from
the original V1 order fact using Python sets, then reconciles every row and metric.
All warehouse commands require the existing billing-disabled BigQuery project.

## Business definitions

- Purchase: the existing V1 order fact's `is_purchase` flag.
- Active purchaser: distinct customer with at least one qualifying order during a calendar month.
- Cohort: first observed purchase month, not necessarily the true lifetime acquisition month.
- Cohort retention: active members of the original cohort in month M0–M12 divided by original cohort size.
- Returning purchaser: active this month and first purchase before this month.
- Consecutive-month retention: customers active both this month and the previous month divided by previous month's active customers; null for a zero denominator.
- Observation cutoff: first day of the month containing the latest source order, excluded conservatively because the month may be incomplete.
- Missing future cells are omitted; observed months without purchases contain zero. Cohort sizes are based on the fully observed source window. Synthetic data does not establish actual business performance.

## Reproduce

From the repository root in Windows PowerShell:

```powershell
.\.venv\Scripts\python.exe -m src.cohort_analytics_v2 --preflight
.\.venv-dbt\Scripts\dbt.exe build --project-dir dbt_v2 --profiles-dir dbt_v2 --select int_customer_purchase_month_v2 mart_customer_cohort_retention_v2 mart_monthly_purchase_retention_v2
.\.venv\Scripts\python.exe -m src.cohort_analytics_v2 --export
.\.venv\Scripts\python.exe -m src.benchmark_incremental_v2 --output docs/benchmark-v2.json
```

The self-contained dashboard is `docs/cohort-retention.html` (open in a browser).
The two CSV exports `docs/cohort-retention.csv` and `docs/monthly-retention.csv`
can also be imported into BI tools. They are verified against source facts before export.

## Scalability benchmark

Process 100,000 baseline customers, 10,000 updated customers and 5,000 new customers;
then submit stale and unchanged rows and replay every batch. The acceptance criteria
are 115,000 history versions, 105,000 distinct customers, no additional replay appends,
and no changes from stale or unchanged batches. The run uses the actual Python planner,
runner and durable SQLite manifest with an indexed, in-memory warehouse adapter.
The output records measured local timing and manifest size. These measurements are
not cloud throughput, full ETL timing, or a claim of distributed execution.
