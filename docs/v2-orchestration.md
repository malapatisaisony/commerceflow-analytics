# CommerceFlow V2 orchestration and recovery

## Execution boundaries

- V1 Airflow/Docker continues to orchestrate the original CSV-to-BigQuery-to-dbt pipeline.
- V2 host orchestration uses the existing Windows Python environment, Google Cloud CLI, authorized application default credentials, and the separate dbt environment. It requires explicit live opt-in, checks billing before every live stage and inspects all intended dbt view targets before building.
- The manual `commerceflow_v2_quality_gate` Airflow DAG runs the actual local incremental replay contract, paginated loopback API contract and retention contract in sequence. It makes no warehouse calls. CI tests its dependencies, retry configuration and real task bodies in a network-isolated container.
- Avoid running the V1 refresh pipeline against the underlying baseline while V2 validation is in progress. Do not run multiple writers against the same V2 dataset.

No live jobs run in GitHub Actions and no cloud secrets are required by CI.

## Guarded live run

Prerequisites: a populated V1 baseline, the dedicated V2 validation dataset, intact immutable input batches and local manifest/ledger directories, billing disabled, existing ADC and the two Python/dbt environments. See the [V1 setup guide](v1-implementation-guide.md) for the initial environment.

```powershell
.\.venv\Scripts\python.exe -m src.run_v2_pipeline --live --dbt .\.venv-dbt\Scripts\dbt.exe
```

The orchestrator serially runs:

1. Customer-batch demo and replay validation.
2. Historical customers seeded from the V1 baseline.
3. Date-window backfill and replay.
4. Paginated inventory API snapshot.
5. Inventory freshness.
6. Full V2 dbt build (12 views, 79 data tests).
7. Independent order-to-history reconciliation.
8. Independent purchase-cohort reconciliation and verified exports.

The local JSON journal in `data/v2_pipeline_runs/` records stage status, timestamps and elapsed time. A failure stops downstream tasks. A successful run also writes [redacted stage evidence](v2-validation-results.json) and checks dbt's machine-readable run results. Source freshness is a separate step and can fail if the last successful inventory snapshot is older than the configured threshold.

## Recovery

Do not delete manifest state, recreate tables, force-push, or enable billing to bypass errors. Inspect the failing stage and the journal, retain immutable inputs and targets, and resume only after investigating the cause. Exact replay is safe for registered immutable batches; the API rejects a new day while an earlier snapshot is pending. The host lock prevents overlapping launches of this orchestrator. If a crash leaves `live.lock`, verify that no process or warehouse job is active before removing it. It does not protect against a different machine or direct CLI invocation.

## CI and Airflow

CI builds the pinned Airflow/dbt container, runs V1 DAG tests and the V2 quality-gate tests, parses both dbt projects offline, tests Python recovery/retention behavior and validates the versioned dashboard artifacts. To see the offline DAG in local Airflow, start the existing Docker Compose setup, then manually trigger `commerceflow_v2_quality_gate`. The V2 DAG executes without live access. Docker Compose's existing V1 cloud configuration is separate.

This is a development validation pipeline, not an automatically deployed production service. Sandbox limits and table expiration still apply.
