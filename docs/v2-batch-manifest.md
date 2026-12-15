# V2 batch discovery and durable load plans (Phase 11.2)

This is an offline implementation layer, not a live BigQuery loader. The V1 pilot and its metadata are unchanged.

## Batch input contract

- An isolated V2 input root contains `batch_001/customers.csv`, `batch_002/customers.csv`, and so on. Available batches are sorted numerically; gaps are allowed. Batch IDs use canonical positive integers with at least three digits of zero padding as needed (e.g. `batch_1000`).
- Publish complete files before discovery; incomplete batch directories, duplicate keys, invalid schemas and malformed records fail validation. Never modify an already registered batch. Hashing and parsing use the same in-memory UTF-8 byte snapshot. Header-only batches are valid no-ops. Existing customer schema and type conversion are reused (including UTC normalization).
- This implementation reads a whole customer batch into memory. It does not claim streaming or bounded-memory execution.

## Durable manifest

`BatchManifest` accepts an explicit SQLite path (the eventual V2 runner must use a separate V2 database). The caller supplies a target identifier including the warehouse table's incarnation and its initial committed watermark. Initialization never overwrites existing state.

1. Discover and validate immutable inputs; check the manifest before querying or planning. Recover an existing pending batch before processing a new one. A changed checksum for the same batch ID fails closed.
2. Plan against the current rows for the incoming keys and the global committed watermark. Store the exact canonical payload, checksum, row count, deterministic job ID and proposed watermark transactionally **before** any cloud submission. An empty load has no job ID. Only one pending batch per target is allowed.
3. Recover the saved payload and job ID after interruption; do not recompute a pending plan against a warehouse that may already contain its changes.
4. The eventual warehouse adapter must reconcile the actual appended batch records against the saved canonical payload, including count and digest. Only after reconciliation can `complete()` atomically record success and advance the watermark. Repeating a successful completion does not move the watermark backward.

The manifest does not query BigQuery, prove that a supplied verification digest is genuine, coordinate separate databases or protect against external warehouse writers. The runner must enforce a single writer per target, safe initialization, exact warehouse reconciliation and recovery rules. Missing local metadata, expired/recreated cloud tables and terminal load failures need explicit handling before cloud execution. No warehouse changes are performed by these modules or their offline tests.

The next implementation step is the isolated V2 warehouse adapter and orchestration loop. SCD2 modeling, point-in-time joins, real cloud integration and scalability validation remain pending.
