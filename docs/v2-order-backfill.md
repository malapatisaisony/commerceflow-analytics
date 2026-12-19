# Phase 13: bounded event-date order backfills

Phase 12.2 integrated 1,050 customer versions with all 3,000 curated original order facts, independently reconciled in Python. Its live dbt run passed 48 data tests and seven view builds (55/55), at commit `98bbc3d`.

This milestone adds an independent, parameterized date-window loader for original curated V1 order facts. It does not regenerate the fixed baseline or alter V1. It writes a dedicated labelled BigQuery table `commerceflow_incremental_v2.orders_backfill_v2`, with logical UTC order-date windows. It intentionally uses an unpartitioned physical table: sandbox partition expiration could remove historical date partitions immediately. Physical layout optimization is separate. It copies a selected order/payment projection, not every field or all six source datasets.

## Contract

- Windows are UTC, start-inclusive and end-exclusive, one to 31 days. Non-overlapping ranges can be processed in any order, including older dates after newer dates. Exact replay is supported; a partially overlapping new range fails closed. To fill a gap, request a disjoint date range.
- A local SQLite ledger stores the exact normalized window payload, checksum, expected row count, deterministic warehouse job ID and status before any append. A single pending window must be resolved before a different one. Reconciliation verifies actual rows, total counts and unique order IDs before recording success.
- Existing source changes cause a replay to fail rather than silently replace records. A crash before an append resumes the saved job; a crash after a successful append verifies existing rows rather than submitting again.
- The warehouse table incarnation and schema are checked. Missing local metadata or recreated/expired tables fail closed; retain the Git-ignored `data/v2_order_backfill/ledger.sqlite3` and never manually truncate the isolated table. No cross-process/distributed locking, automatic correction of changed facts, or automatic recovery of terminally failed BigQuery jobs is implemented.
- Billing must be disabled and unlinked before BigQuery calls. Every query has a one-billion-byte cap. Use one writer and stable V1 source data. No paid billing, DML, or V1 writes.

## Reproduce

```powershell
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
.\.venv\Scripts\python.exe -m src.order_backfill_v2 --demo
```

The demo loads November 2026, then May 2024, then June 2025 windows (14 days each; exact counts come from the existing V1 facts), then replays all three without append calls. Use arbitrary disjoint windows with:

```powershell
.\.venv\Scripts\python.exe -m src.order_backfill_v2 --start 2025-07-01 --end 2025-07-15
```

This is a bounded curated-fact backfill demonstration on synthetic data, not a complete replacement for the original raw-source pipeline. Nine offline tests exercise replay, overlaps, drift, missing metadata and fault recovery with a fake warehouse and temporary SQLite files. Real BigQuery results require a successful live execution.
