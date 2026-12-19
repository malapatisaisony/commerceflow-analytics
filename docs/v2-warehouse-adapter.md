# V2 warehouse adapter and recovery loop (Phase 11.3)

The runner connects immutable customer batches, the pure planner, persistent SQLite manifests and a warehouse adapter. The V1 pilot is unchanged. This step adds offline-testable code; it does not provision or query a live warehouse.

## Execution contract

- Use the isolated `commerceflow_incremental_v2.customers_history` US table, with the nine required customer fields plus required `batch_id` (STRING). A new manifest may only bind to an empty table; the first input batch can seed the baseline. The manifest is bound to the table creation timestamp and name. Do not delete/reset the manifest or reuse it with a recreated table.
- Run only one writer against a dedicated V2 table. SQLite transactions do not coordinate separate processes across machines. Do not externally edit or truncate the warehouse. The adapter checks the table incarnation before queries and loads; this is not a distributed lock.
- Recover a pending batch before newer batches, using the original immutable input and persisted payload/job ID. Numeric batch IDs may have gaps, but a newly registered ID must exceed previously registered IDs. Reject conflicting checksums and unexpectedly preexisting unregistered warehouse batches.
- For a new batch, query the latest rows only for incoming customer IDs. `DENSE_RANK` exposes duplicate latest versions instead of silently choosing one. The committed global watermark remains independent of the queried subset.
- Persist the planned payload before submission. Use `WRITE_APPEND` and `CREATE_NEVER` with the deterministic job ID; recover duplicate submissions. Check destination, job type, disposition and row count. A terminal failed job remains pending and requires explicit operator recovery; automatic retry with a different ID is not implemented.
- Reconcile exact canonical customer payloads filtered by batch ID, not the entire history. If a previously submitted batch is already present with the exact payload, complete its pending manifest without another submission. Partial or mismatched warehouse content fails closed. No-op and successful replays submit no append job; a replay checks the saved payload against existing batch rows.
- This approach limits returned rows, not necessarily BigQuery bytes scanned. Each query has a one-billion-byte cap. Replaying many old batches has cumulative query cost. Benchmarking, physical layout optimization, cloud verification and quota checks remain separate work.

## Verification

Run `python -m unittest discover -s tests -p "test_incremental*v2.py" -v` in the project environment. Runner tests use an in-memory warehouse and real temporary SQLite files; adapter tests use mocked Google SDK clients. Neither makes cloud calls. Tests exercise multiple batches, no-ops, stale versions, interrupted appends, recovery without replanning, immutable inputs and failed reconciliation. Live provisioning, the CLI, real BigQuery loads and dbt integration are still pending.
