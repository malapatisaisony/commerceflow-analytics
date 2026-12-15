"""Durable V2 load plans. Warehouse reconciliation is the caller's responsibility."""
import hashlib
import json
import sqlite3
from contextlib import contextmanager
from datetime import date, datetime
from pathlib import Path

from src.incremental_batches_v2 import CustomerBatch, batch_number
from src.incremental_v2 import BatchPlan, index_customers, utc


def stamp(value: datetime | None) -> str | None:
    return None if value is None else utc(value).isoformat(timespec="microseconds")


def encode_value(value):
    if isinstance(value, datetime):
        return stamp(value)
    if isinstance(value, date):
        return value.isoformat()
    raise TypeError(f"Unsupported payload value: {type(value).__name__}")


def canonical_payload(rows) -> str:
    """Stable JSON for validated customer rows, independent of input order."""
    indexed = index_customers(rows)
    return json.dumps([indexed[key] for key in sorted(indexed)], default=encode_value,
                      sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False)


def digest(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


class BatchManifest:
    """Use a fresh database per V2 environment; single warehouse writer per target.

    target_id must identify the physical table incarnation, not only its name.
    Register before submitting a load; recover persisted payload before replanning.
    Complete only after exact batch payload reconciliation, not job success alone.
    """

    def __init__(self, path: Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.connection() as conn:
            conn.executescript("""
                CREATE TABLE IF NOT EXISTS v2_targets (
                    target_id TEXT PRIMARY KEY,
                    watermark TEXT
                );
                CREATE TABLE IF NOT EXISTS v2_batches (
                    target_id TEXT NOT NULL REFERENCES v2_targets(target_id),
                    batch_id TEXT NOT NULL,
                    checksum TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    payload_digest TEXT NOT NULL,
                    row_count INTEGER NOT NULL CHECK(row_count >= 0),
                    job_id TEXT UNIQUE,
                    previous_watermark TEXT,
                    candidate_watermark TEXT,
                    status TEXT NOT NULL CHECK(status IN ('PENDING','SUCCESS')),
                    PRIMARY KEY(target_id, batch_id),
                    CHECK((row_count = 0 AND job_id IS NULL) OR
                          (row_count > 0 AND job_id IS NOT NULL))
                );
                CREATE UNIQUE INDEX IF NOT EXISTS v2_single_pending
                ON v2_batches(target_id) WHERE status = 'PENDING';
            """)

    @contextmanager
    def connection(self):
        conn = sqlite3.connect(self.path, timeout=30)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA foreign_keys=ON")
            with conn:
                yield conn
        finally:
            conn.close()

    def initialize(self, target_id: str, watermark: datetime | None):
        if not target_id.strip():
            raise ValueError("Target ID must not be empty")
        with self.connection() as conn:
            conn.execute("INSERT OR IGNORE INTO v2_targets VALUES (?, ?)",
                         (target_id, stamp(watermark)))

    @staticmethod
    def _state(conn, target_id):
        row = conn.execute("SELECT watermark FROM v2_targets WHERE target_id=?", (target_id,)).fetchone()
        if row is None:
            raise ValueError("Unknown target")
        return row["watermark"]

    def watermark(self, target_id: str) -> datetime | None:
        with self.connection() as conn:
            value = self._state(conn, target_id)
            return datetime.fromisoformat(value) if value is not None else None

    def lookup(self, target_id: str, batch: CustomerBatch) -> dict | None:
        batch_number(batch.batch_id)
        with self.connection() as conn:
            row = conn.execute("SELECT * FROM v2_batches WHERE target_id=? AND batch_id=?",
                               (target_id, batch.batch_id)).fetchone()
            if row is not None and row["checksum"] != batch.checksum:
                raise ValueError("Batch contents changed after registration")
            return dict(row) if row is not None else None

    def pending(self, target_id: str) -> dict | None:
        with self.connection() as conn:
            row = conn.execute("SELECT * FROM v2_batches WHERE target_id=? AND status='PENDING'",
                               (target_id,)).fetchone()
            return dict(row) if row is not None else None

    def register(self, target_id: str, batch: CustomerBatch, plan: BatchPlan) -> dict:
        batch_number(batch.batch_id)
        if len(batch.checksum) != 64 or any(c not in "0123456789abcdef" for c in batch.checksum):
            raise ValueError("Invalid SHA-256 checksum")
        incoming = index_customers(batch.rows)
        classified = index_customers(plan.records_to_load + plan.unchanged + plan.stale)
        if incoming != classified:
            raise ValueError("Plan does not classify the exact batch")
        previous = stamp(plan.previous_watermark)
        candidate = stamp(plan.candidate_watermark)
        timestamps = [stamp(row["updated_at"]) for row in plan.records_to_load]
        expected = max(([previous] if previous is not None else []) + timestamps, default=None)
        if candidate != expected:
            raise ValueError("Invalid candidate watermark")
        payload = canonical_payload(plan.records_to_load)
        payload_digest = digest(payload)
        count = len(plan.records_to_load)
        job_id = ("cf_v2_" + digest(json.dumps([target_id, batch.batch_id, batch.checksum, payload_digest]))) if count else None
        values = (target_id, batch.batch_id, batch.checksum, payload, payload_digest,
                  count, job_id, previous, candidate)
        with self.connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            existing = conn.execute("SELECT * FROM v2_batches WHERE target_id=? AND batch_id=?",
                                    (target_id, batch.batch_id)).fetchone()
            if existing is not None:
                if tuple(existing)[:-1] != values:
                    raise ValueError("Batch plan conflicts with persisted manifest; recover saved plan")
                return dict(existing)
            if self._state(conn, target_id) != previous:
                raise ValueError("Committed watermark changed before registration")
            if conn.execute("SELECT 1 FROM v2_batches WHERE target_id=? AND status='PENDING'", (target_id,)).fetchone():
                raise ValueError("Recover pending batch before registering another")
            conn.execute("INSERT INTO v2_batches VALUES (?,?,?,?,?,?,?,?,?,'PENDING')", values)
            row = conn.execute("SELECT * FROM v2_batches WHERE target_id=? AND batch_id=?",
                               (target_id, batch.batch_id)).fetchone()
            return dict(row)

    def complete(self, target_id: str, batch_id: str, *, job_id: str | None,
                 verified_count: int, verified_digest: str) -> None:
        with self.connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute("SELECT * FROM v2_batches WHERE target_id=? AND batch_id=?",
                               (target_id, batch_id)).fetchone()
            if row is None:
                raise ValueError("Unknown batch")
            if (row["job_id"], row["row_count"], row["payload_digest"]) != (job_id, verified_count, verified_digest):
                raise ValueError("Batch reconciliation mismatch")
            if row["status"] == "SUCCESS":
                return
            if self._state(conn, target_id) != row["previous_watermark"]:
                raise ValueError("Committed watermark changed before completion")
            conn.execute("UPDATE v2_targets SET watermark=? WHERE target_id=?",
                         (row["candidate_watermark"], target_id))
            conn.execute("UPDATE v2_batches SET status='SUCCESS' WHERE target_id=? AND batch_id=?",
                         (target_id, batch_id))
