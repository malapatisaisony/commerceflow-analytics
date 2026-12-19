import hashlib
import unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from src.incremental_batches_v2 import CustomerBatch
from src.incremental_manifest_v2 import BatchManifest, canonical_payload
from src.incremental_runner_v2 import IncrementalRunner

T1 = datetime(2026, 12, 1, tzinfo=timezone.utc)
T2 = T1 + timedelta(days=1)
T3 = T2 + timedelta(days=1)


def customer(key, timestamp=T1, segment="new"):
    return {"customer_id": key, "first_name": "Test", "last_name": "Customer", "email": key + "@example.invalid",
            "signup_date": date(2026, 1, 1), "country": "US", "state": "NY",
            "customer_segment": segment, "updated_at": timestamp}


def batch(number, *rows):
    return CustomerBatch(f"batch_{number:03d}", hashlib.sha256(canonical_payload(rows).encode()).hexdigest(), rows)


class FakeWarehouse:
    target_id = "fake.table|incarnation1"

    def __init__(self):
        self.history = {}
        self.jobs = []
        self.reads = []
        self.fail = None

    def is_empty(self):
        return not any(self.history.values())

    def current_rows(self, keys):
        self.reads.append(keys)
        current = {}
        for rows in self.history.values():
            for row in rows:
                key = row["customer_id"]
                if key in keys and (key not in current or row["updated_at"] > current[key]["updated_at"]):
                    current[key] = row
        return list(current.values())

    def batch_rows(self, batch_id):
        return self.history.get(batch_id, [])

    def append(self, batch_id, payload, job_id):
        self.jobs.append(job_id)
        if self.fail == "before":
            raise RuntimeError("Interrupted before load")
        rows = [dict(row, updated_at=datetime.fromisoformat(row["updated_at"]),
                     signup_date=date.fromisoformat(row["signup_date"])) for row in payload]
        self.history[batch_id] = rows
        if self.fail == "after":
            raise RuntimeError("Interrupted after load")


class TestRunner(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.db = Path(tmp.name) / "manifest.sqlite3"
        self.manifest = BatchManifest(self.db)
        self.warehouse = FakeWarehouse()
        self.runner = IncrementalRunner(self.manifest, self.warehouse)

    def test_multi_batch_and_replay(self):
        batches = [batch(1, customer("a"), customer("b")),
                   batch(2, customer("a", T3, "loyal")),
                   batch(3, customer("b", T2, "regular"), customer("c", T1)),
                   batch(4, customer("a", T3, "loyal"), customer("b", T1)), batch(5)]
        results = self.runner.run(list(reversed(batches)))
        self.assertEqual([r.status for r in results], ["LOADED", "LOADED", "LOADED", "NOOP", "NOOP"])
        self.assertEqual([r.verified_rows for r in results], [2, 1, 2, 0, 0])
        self.assertEqual(self.manifest.watermark(self.runner.target), T3)
        self.assertEqual(self.warehouse.reads, [["a", "b"], ["a"], ["b", "c"], ["a", "b"]])
        self.assertEqual(len(self.warehouse.jobs), 3)
        self.assertTrue(all(r.status == "REPLAY" for r in self.runner.run(batches)))
        self.assertEqual(len(self.warehouse.jobs), 3)

    def test_recover_before_append(self):
        item = batch(1, customer("a"))
        self.warehouse.fail = "before"
        with self.assertRaises(RuntimeError):
            self.runner.process(item)
        self.assertIsNone(self.manifest.watermark(self.runner.target))
        self.warehouse.fail = None
        reopened = IncrementalRunner(BatchManifest(self.db), self.warehouse)
        self.assertEqual(reopened.process(item).status, "RECOVERED")
        self.assertEqual(self.warehouse.jobs[0], self.warehouse.jobs[1])
        self.assertEqual(len(self.warehouse.reads), 1)

    def test_recover_after_append_no_second_submission(self):
        item = batch(1, customer("a"))
        self.warehouse.fail = "after"
        with self.assertRaises(RuntimeError):
            self.runner.process(item)
        self.assertIsNone(self.manifest.watermark(self.runner.target))
        self.warehouse.fail = None
        reopened = IncrementalRunner(BatchManifest(self.db), self.warehouse)
        self.assertEqual(reopened.process(item).status, "RECOVERED")
        self.assertEqual(len(self.warehouse.jobs), 1)
        self.assertEqual(self.manifest.watermark(self.runner.target), T1)

    def test_pending_first(self):
        item = batch(1, customer("a"))
        self.warehouse.fail = "before"
        with self.assertRaises(RuntimeError):
            self.runner.process(item)
        self.warehouse.fail = None
        next_item = batch(2, customer("a", T2))
        with self.assertRaisesRegex(ValueError, "Pending"):
            self.runner.run([next_item])
        self.assertEqual([r.status for r in self.runner.run([next_item, item])], ["RECOVERED", "LOADED"])

    def test_partial_recovery_fails(self):
        item = batch(1, customer("a"), customer("b"))
        self.warehouse.fail = "after"
        with self.assertRaises(RuntimeError):
            self.runner.process(item)
        self.warehouse.history[item.batch_id].pop()
        with self.assertRaisesRegex(ValueError, "reconciliation"):
            self.runner.process(item)
        self.assertEqual(len(self.warehouse.jobs), 1)
        self.assertIsNone(self.manifest.watermark(self.runner.target))

    def test_replay_missing_data_fails_without_append(self):
        item = batch(1, customer("a"))
        self.runner.process(item)
        del self.warehouse.history[item.batch_id]
        with self.assertRaisesRegex(ValueError, "reconciliation"):
            self.runner.process(item)
        self.assertEqual(len(self.warehouse.jobs), 1)

    def test_changed_batch_fails_before_other_writes(self):
        self.runner.process(batch(1, customer("a")))
        with self.assertRaisesRegex(ValueError, "changed"):
            self.runner.run([batch(2, customer("b")), batch(1, customer("a", T2))])
        self.assertEqual(len(self.warehouse.jobs), 1)

    def test_missing_metadata_fails_for_nonempty_table(self):
        self.runner.process(batch(1, customer("a")))
        with self.assertRaisesRegex(ValueError, "Nonempty"):
            IncrementalRunner(BatchManifest(self.db.with_name("other.sqlite3")), self.warehouse)

    def test_recreated_table_fails(self):
        self.warehouse.target_id = "fake.table|incarnation2"
        with self.assertRaisesRegex(ValueError, "incarnation"):
            IncrementalRunner(self.manifest, self.warehouse)

    def test_unregistered_batch_fails(self):
        self.warehouse.history["batch_001"] = [customer("a")]
        with self.assertRaisesRegex(ValueError, "Unregistered"):
            self.runner.process(batch(1, customer("a")))

    def test_old_new_batch_id_fails(self):
        self.runner.process(batch(3, customer("a")))
        with self.assertRaisesRegex(ValueError, "precedes"):
            self.runner.process(batch(2, customer("b")))

    def test_duplicate_batch_ids_fail(self):
        with self.assertRaisesRegex(ValueError, "Duplicate batch ID"):
            self.runner.run([batch(1), batch(1)])


if __name__ == "__main__":
    unittest.main()
