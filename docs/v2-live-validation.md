# Phase 11.4: isolated BigQuery sandbox integration validation

This command is opt-in and is not a general production ingestion CLI. It uses the existing V2 customer planner, manifest, runner and adapter. It never references, updates or deletes V1 datasets.

## Preconditions

- Use the existing `commerceflow-analytics` Google Cloud project, US BigQuery sandbox, authenticated Google Cloud CLI, application default credentials and existing Python environment. Keep billing disabled and unlinked throughout the run.
- An authenticated read-only Google Cloud CLI billing check must confirm the exact project ID, disabled billing and no linked account before any BigQuery operations. The CLI may use a different authenticated user than application default credentials; both operations explicitly target the same project. If verification fails or is unavailable, execution stops. Do not enable billing to get past this check.
- Use one process and one writer against the dedicated dataset. Only reuse resources labeled `commerceflow=v2-validation`. No automatic truncation, deletion or overwrite occurs. The adapter verifies the full required schema and table incarnation.
- Sandbox objects expire. The table is created with a 59-day expiration and the dataset has a 60-day default. Preserve `data/v2_live_validation/` (ignored by Git), including the input CSV bytes and SQLite manifest. If the table or dataset disappears while metadata exists, execution stops rather than recreating it.

## Run

From the repository root with the existing virtual environment:

```powershell
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
.\.venv\Scripts\python.exe -m src.validate_live_v2 --live
```

The explicit flag authorizes creating the isolated dataset/table and loading only the tiny synthetic fixtures once the billing check passes. Running without the flag fails before cloud operations. No cloud credential is written into the repository.

## Expected results

| Batch | Scenario | New history rows |
|---|---|---:|
| 001 | Seed A and B | 2 |
| 002 | New A version | 1 |
| 003 | B version older than global watermark plus new late C | 2 |
| 004 | Unchanged A and stale B | 0 |
| 005 | Header-only input | 0 |

Five successful manifests, five history rows, three current customers and three nonempty append manifests. Expected committed watermark: 2026-12-03 00:00:00 UTC. All five batches replay with zero append calls, unchanged manifest, unchanged watermark and unchanged warehouse counts. Latest customer payloads are verified exactly.

The script can resume with the same immutable input files and manifest. Do not delete the manifest, change fixtures, add external writers, enable billing or force a fresh table after an error. Terminal failed load jobs still require explicit operator recovery. The script retains the local metadata and existing cloud resources on failure.

## Evidence and limitations

The new offline tests simulate the complete run and replay using the fake warehouse and real temporary SQLite files; they also test billing validation, fixture immutability and mocked provisioning. They do not establish live integration. Append job counts, history and replay are verified by the live run only when its terminal output reports success. Cloud quotas, separate credential/API permissions and sandbox expiration may prevent live execution. The existing adapter caps each query's bytes; this is not a benchmark or a guarantee of cost if billing changes. Airflow/dbt integration, broader source coverage and scale testing remain separate phases.
