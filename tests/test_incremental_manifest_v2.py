import unittest
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from src.incremental_batches_v2 import CustomerBatch
from src.incremental_manifest_v2 import BatchManifest, canonical_payload, digest
from src.incremental_v2 import plan_batch

T1 = datetime(2026, 12, 1, tzinfo=timezone.utc)
T2 = T1 + timedelta(days=1)
T3 = T2 + timedelta(days=1)


def row(key, timestamp=T2, segment="new"):
    return {"customer_id": key, "updated_at": timestamp, "customer_segment": segment}


class TestManifest(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "v2.sqlite3"
        self.store = BatchManifest(self.path)
        self.target = "project.dataset.history@incarnation1"
        self.store.initialize(self.target, T1)
        self.batch = CustomerBatch("batch_001", "a" * 64, (row("a"),))
        self.plan = plan_batch(self.batch.rows, [], global_watermark=T1)

    def register(self):
        return self.store.register(self.target, self.batch, self.plan)

    def complete(self, manifest, **changes):
        kwargs = dict(job_id=manifest["job_id"], verified_count=manifest["row_count"],
                      verified_digest=manifest["payload_digest"])
        kwargs.update(changes)
        self.store.complete(self.target, manifest["batch_id"], **kwargs)

    def test_pending_recovery(self):
        original = self.register()
        self.store = BatchManifest(self.path)
        self.assertEqual(self.store.pending(self.target), original)
        self.assertEqual(self.store.lookup(self.target, self.batch), original)
        self.assertEqual(self.store.watermark(self.target), T1)
        self.assertEqual(original["payload"], canonical_payload(self.batch.rows))

    def test_reconcile_then_commit_and_replay(self):
        pending = self.register()
        self.complete(pending)
        self.complete(pending)
        self.assertEqual(self.store.lookup(self.target, self.batch)["status"], "SUCCESS")
        self.assertIsNone(self.store.pending(self.target))
        self.assertEqual(self.store.watermark(self.target), T2)

    def test_wrong_digest_preserves_state(self):
        pending = self.register()
        with self.assertRaisesRegex(ValueError, "reconciliation"):
            self.complete(pending, verified_digest="wrong")
        self.assertEqual(self.store.watermark(self.target), T1)
        self.assertEqual(self.store.pending(self.target), pending)

    def test_wrong_count_or_job(self):
        pending = self.register()
        for kw in ({"verified_count": 0}, {"job_id": "other"}):
            with self.assertRaises(ValueError):
                self.complete(pending, **kw)
        self.assertEqual(self.store.watermark(self.target), T1)

    def test_noop_manifest(self):
        batch = CustomerBatch("batch_002", "b" * 64, ())
        plan = plan_batch([], [], global_watermark=T1)
        m = self.store.register(self.target, batch, plan)
        self.assertIsNone(m["job_id"])
        self.assertEqual(m["row_count"], 0)
        self.assertEqual(m["payload_digest"], digest("[]"))
        self.complete(m)
        self.assertEqual(self.store.lookup(self.target, batch)["status"], "SUCCESS")
        self.assertEqual(self.store.watermark(self.target), T1)

    def test_multiple_batches_and_old_replay(self):
        first = self.register()
        self.complete(first)
        batch = CustomerBatch("batch_002", "b" * 64, (row("a", T3, "loyal"), row("b", T1)))
        plan = plan_batch(batch.rows, self.batch.rows, global_watermark=T2)
        second = self.store.register(self.target, batch, plan)
        self.complete(second)
        self.complete(first)
        self.assertEqual(self.store.watermark(self.target), T3)
        self.assertEqual(second["row_count"], 2)
        self.assertNotEqual(first["job_id"], second["job_id"])

    def test_one_pending_per_target(self):
        self.register()
        with self.assertRaisesRegex(ValueError, "pending"):
            self.store.register(self.target, replace(self.batch, batch_id="batch_002"), self.plan)

    def test_checksum_change_rejected(self):
        self.register()
        with self.assertRaisesRegex(ValueError, "changed"):
            self.store.lookup(self.target, replace(self.batch, checksum="b" * 64))

    def test_idempotent_registration(self):
        self.assertEqual(self.register(), self.register())

    def test_stale_plan_rejected(self):
        self.complete(self.register())
        with self.assertRaisesRegex(ValueError, "watermark"):
            self.store.register(self.target, replace(self.batch, batch_id="batch_002"), self.plan)

    def test_incorrect_plan_rejected(self):
        with self.assertRaisesRegex(ValueError, "exact batch"):
            self.store.register(self.target, self.batch, replace(self.plan, inserts=()))
        with self.assertRaisesRegex(ValueError, "candidate"):
            self.store.register(self.target, self.batch, replace(self.plan, candidate_watermark=T3))

    def test_separate_incarnation(self):
        first = self.register()
        other = self.target + "-new"
        self.store.initialize(other, T1)
        second = self.store.register(other, self.batch, self.plan)
        self.assertNotEqual(first["job_id"], second["job_id"])

    def test_initial_empty_target(self):
        target = "empty"
        self.store.initialize(target, None)
        plan = plan_batch(self.batch.rows, [], global_watermark=None)
        m = self.store.register(target, self.batch, plan)
        self.store.complete(target, self.batch.batch_id, job_id=m["job_id"],
                            verified_count=1, verified_digest=m["payload_digest"])
        self.assertEqual(self.store.watermark(target), T2)

    def test_payload_order_independent(self):
        rows = [row("b"), row("a")]
        self.assertEqual(canonical_payload(rows), canonical_payload(rows[::-1]))
