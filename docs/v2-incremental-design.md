# V2 incremental customer ingestion

## Batch planning (Phase 11.1)

`src/incremental_v2.py` plans changes against the latest warehouse rows for the incoming customer IDs, with an explicit committed target watermark. It has no I/O or warehouse side effects. Input rows must already be schema-validated.

- Each batch allows arbitrary numbers of distinct customer keys, including zero.
- A newer per-key version is accepted even when its timestamp is at or below the global watermark. An older per-key version is stale and is not inserted into historical validity intervals. Identical versions are unchanged; conflicting equal-time versions and duplicate keys fail planning.
- The candidate watermark never moves backward. It is only a proposed state; the loader must commit it after successful warehouse reconciliation.
- Results have deterministic key ordering within each classification. The caller must provide every matching current row and serialize planning/loading for one target. The planner does not prove that a missing row really is absent in the warehouse.

Run the focused tests from the repository root:

```powershell
.\.venv\Scripts\python.exe -m unittest discover -s tests -p test_incremental_v2.py -v
```

The tests simulate several batches, zero-change processing, timestamp conflicts, duplicates and replay. They do not verify BigQuery jobs, persisted batch identity, crash recovery or SCD2 integration. The existing V1 pilot remains unchanged.

Next: immutable batch discovery/validation, persistent V2 batch manifests and no-op completion, targeted warehouse reads, recoverable load execution and dbt historical models. Use isolated V2 state and warehouse tables; do not reset V1 metadata.
