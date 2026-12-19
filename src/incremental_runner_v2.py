"""Single-writer orchestration for immutable customer batches and durable manifests."""
import json
from dataclasses import dataclass
from typing import Protocol

from src.incremental_batches_v2 import CustomerBatch, batch_number
from src.incremental_manifest_v2 import BatchManifest, canonical_payload, digest
from src.incremental_v2 import plan_batch


class Warehouse(Protocol):
    target_id: str

    def is_empty(self) -> bool: ...
    def current_rows(self, keys: list[str]) -> list[dict]: ...
    def batch_rows(self, batch_id: str) -> list[dict]: ...
    def append(self, batch_id: str, payload: list[dict], job_id: str) -> None: ...


@dataclass(frozen=True)
class BatchOutcome:
    batch_id: str
    status: str
    verified_rows: int


class IncrementalRunner:
    """One writer per physical table, with a retained local manifest and inputs.

    Recover an already-committed warehouse append using exact batch contents.
    Never replan a PENDING batch. SUCCESS replay verifies stored contents without
    submitting jobs. Fail closed on unexpected contents or missing metadata.
    """

    def __init__(self, manifest: BatchManifest, warehouse: Warehouse):
        self.manifest = manifest
        self.warehouse = warehouse
        self.target = warehouse.target_id
        with manifest.connection() as conn:
            targets = [r[0] for r in conn.execute("SELECT target_id FROM v2_targets")]
        if targets and targets != [self.target]:
            raise ValueError("Metadata belongs to another table incarnation; do not reset it")
        if not targets:
            if not warehouse.is_empty():
                raise ValueError("Nonempty warehouse without manifest; recovery required")
            manifest.initialize(self.target, None)

    def _reconcile(self, row: dict, *, allow_append: bool) -> None:
        payload = json.loads(row["payload"])
        if len(payload) != row["row_count"] or digest(row["payload"]) != row["payload_digest"]:
            raise ValueError("Corrupt persisted manifest payload")
        batch_id = row["batch_id"]
        actual = self.warehouse.batch_rows(batch_id)
        if not actual and payload and allow_append:
            self.warehouse.append(batch_id, payload, row["job_id"])
            actual = self.warehouse.batch_rows(batch_id)
        actual_payload = canonical_payload(actual)
        if actual_payload != row["payload"] or len(actual) != row["row_count"]:
            raise ValueError(f"Warehouse reconciliation mismatch for {batch_id}")
        self.manifest.complete(self.target, batch_id, job_id=row["job_id"],
                               verified_count=len(actual), verified_digest=digest(actual_payload))

    def process(self, batch: CustomerBatch) -> BatchOutcome:
        pending = self.manifest.pending(self.target)
        if pending is not None and pending["batch_id"] != batch.batch_id:
            raise ValueError("Recover the pending batch before processing another")
        row = self.manifest.lookup(self.target, batch)
        if row is not None:
            success = row["status"] == "SUCCESS"
            self._reconcile(row, allow_append=not success)
            return BatchOutcome(batch.batch_id, "REPLAY" if success else "RECOVERED", row["row_count"])
        with self.manifest.connection() as conn:
            ids = [r[0] for r in conn.execute("SELECT batch_id FROM v2_batches WHERE target_id=?", (self.target,))]
        if ids and batch_number(batch.batch_id) <= max(map(batch_number, ids)):
            raise ValueError("New batch ID precedes a registered batch")
        if self.warehouse.batch_rows(batch.batch_id):
            raise ValueError("Unregistered warehouse batch; refusing to replan")
        keys = sorted({row["customer_id"] for row in batch.rows})
        current = self.warehouse.current_rows(keys) if keys else []
        plan = plan_batch(batch.rows, current, global_watermark=self.manifest.watermark(self.target))
        row = self.manifest.register(self.target, batch, plan)
        self._reconcile(row, allow_append=True)
        return BatchOutcome(batch.batch_id, "LOADED" if row["row_count"] else "NOOP", row["row_count"])

    def run(self, batches: list[CustomerBatch]) -> list[BatchOutcome]:
        ordered = sorted(batches, key=lambda b: batch_number(b.batch_id))
        by_id = {b.batch_id: b for b in ordered}
        if len(by_id) != len(ordered):
            raise ValueError("Duplicate batch ID in input")
        # Check all registered IDs for changed checksums before making any writes.
        for batch in ordered:
            self.manifest.lookup(self.target, batch)
        pending = self.manifest.pending(self.target)
        if pending is not None:
            pending_id = pending["batch_id"]
            if pending_id not in by_id:
                raise ValueError("Pending batch input missing; restore the immutable file")
            ordered = [by_id[pending_id]] + [b for b in ordered if b.batch_id != pending_id]
        return [self.process(batch) for batch in ordered]
