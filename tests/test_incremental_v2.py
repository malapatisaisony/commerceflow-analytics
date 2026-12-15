import unittest
from datetime import datetime, timedelta, timezone

from src.incremental_v2 import plan_batch

T1 = datetime(2026, 12, 1, tzinfo=timezone.utc)
T2 = T1 + timedelta(days=1)
T3 = T2 + timedelta(days=1)
T4 = T3 + timedelta(days=1)


def customer(key, timestamp=T1, segment="new"):
    return {"customer_id": key, "updated_at": timestamp, "customer_segment": segment}


class TestBatchPlanning(unittest.TestCase):
    def test_multiple_batches_and_replay(self):
        current = {"a": customer("a"), "b": customer("b")}
        watermark = T1
        batches = [
            [customer("a", T2, "regular"), customer("c", T2)],
            [customer("a", T3, "loyal"), customer("d", T2), customer("b", T3)],
            [customer("a", T3, "loyal"), customer("b", T1)],
            [],
        ]
        expected = [(1, 1, 0, 0), (1, 2, 0, 0), (0, 0, 1, 1), (0, 0, 0, 0)]
        for batch, counts in zip(batches, expected):
            subset = [current[r["customer_id"]] for r in batch if r["customer_id"] in current]
            plan = plan_batch(batch, subset, global_watermark=watermark)
            self.assertEqual(tuple(map(len, (plan.inserts, plan.updates, plan.unchanged, plan.stale))), counts)
            current.update({r["customer_id"]: r for r in plan.records_to_load})
            watermark = plan.candidate_watermark
        self.assertEqual(len(current), 4)
        self.assertEqual(watermark, T3)
        self.assertEqual(current["a"]["customer_segment"], "loyal")
        replay = plan_batch(batches[1], [current[k] for k in ("a", "b", "d")], global_watermark=watermark)
        self.assertEqual(len(replay.unchanged), 3)
        self.assertFalse(replay.records_to_load)

    def test_global_watermark_not_subset_max(self):
        plan = plan_batch([customer("a", T2, "regular"), customer("b", T2)],
                          [customer("a")], global_watermark=T3)
        self.assertEqual(len(plan.late_arrivals), 2)
        self.assertEqual(plan.candidate_watermark, T3)

    def test_new_key_at_old_timestamp_accepted(self):
        plan = plan_batch([customer("a")], [], global_watermark=T3)
        self.assertEqual(len(plan.inserts), 1)
        self.assertEqual(len(plan.late_arrivals), 1)

    def test_new_version_advances_watermark(self):
        plan = plan_batch([customer("a", T4)], [], global_watermark=T3)
        self.assertEqual(plan.candidate_watermark, T4)

    def test_empty_batch_preserves_watermark(self):
        plan = plan_batch([], [], global_watermark=T3)
        self.assertEqual(plan.candidate_watermark, T3)
        self.assertFalse(plan.records_to_load)

    def test_empty_initial_target(self):
        plan = plan_batch([customer("a")], [], global_watermark=None)
        self.assertEqual(plan.candidate_watermark, T1)

    def test_conflict_fails(self):
        with self.assertRaisesRegex(ValueError, "Conflicting"):
            plan_batch([customer("a", T1, "loyal")], [customer("a")], global_watermark=T1)

    def test_duplicate_incoming_key_fails(self):
        with self.assertRaisesRegex(ValueError, "Duplicate"):
            plan_batch([customer("a"), customer("a", T2)], [], global_watermark=T1)

    def test_duplicate_current_key_fails(self):
        with self.assertRaisesRegex(ValueError, "Duplicate"):
            plan_batch([customer("a", T2)], [customer("a"), customer("a")], global_watermark=T1)

    def test_unrelated_current_key_fails(self):
        with self.assertRaisesRegex(ValueError, "restricted"):
            plan_batch([customer("a")], [customer("b")], global_watermark=T1)

    def test_current_ahead_of_watermark_fails(self):
        with self.assertRaisesRegex(ValueError, "ahead"):
            plan_batch([customer("a", T3)], [customer("a", T2)], global_watermark=T1)

    def test_naive_timestamp_fails(self):
        with self.assertRaisesRegex(ValueError, "timezone-aware"):
            plan_batch([customer("a", T1.replace(tzinfo=None))], [], global_watermark=T1)

    def test_equivalent_timezone_replays(self):
        shifted = T1.astimezone(timezone(timedelta(hours=-5)))
        plan = plan_batch([customer("a", shifted)], [customer("a")], global_watermark=T1)
        self.assertEqual(len(plan.unchanged), 1)

    def test_missing_key_fails(self):
        with self.assertRaisesRegex(ValueError, "customer_id"):
            plan_batch([{"updated_at": T1}], [], global_watermark=T1)

    def test_deterministic_order_and_input_not_modified(self):
        incoming = [customer("b", T2), customer("a", T2)]
        snapshot = [dict(r) for r in incoming]
        plan = plan_batch(incoming, [], global_watermark=T1)
        self.assertEqual([r["customer_id"] for r in plan.inserts], ["a", "b"])
        self.assertEqual(incoming, snapshot)


if __name__ == "__main__":
    unittest.main()
