import unittest
from datetime import date, datetime, timezone, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

from src.incremental_manifest_v2 import BatchManifest
from src.validate_main_analytics_v2 import (
    plan_inputs, fixture_content, persist_batches, order_fingerprint, run_batches, expected_attributions,
)
from test_incremental_runner_v2 import FakeWarehouse

T = datetime(2026, 1, 1, tzinfo=timezone.utc)


class TestMainAnalytics(unittest.TestCase):
    def setUp(self):
        self.customers = [
            dict(customer_id=f"CUST-{i:06d}", first_name="Test", last_name="Customer",
                 email=f"customer{i}@example.invalid", signup_date=date(2026,1,1),
                 country="US", state="NY", customer_segment="new", updated_at=T)
            for i in range(1000)
        ]
        self.orders = [
            dict(order_id=f"O{i}-{j}", customer_id=c["customer_id"], order_timestamp=T + timedelta(days=j+1))
            for i,c in enumerate(self.customers) for j in range(3)
        ]
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def test_full_baseline_and_replay(self):
        planned = plan_inputs(self.customers, self.orders)
        self.assertEqual([len(x) for x in planned], [1000,25,25,50,0])
        expected = expected_attributions(planned, self.orders)
        self.assertEqual(len(expected), 3000)
        self.assertEqual(sum(seg == "regular" for seg, _ in expected.values()), 100)
        batches = persist_batches(self.root, fixture_content(planned), order_fingerprint(self.orders))
        warehouse = FakeWarehouse()
        manifest = BatchManifest(self.root / "manifest.sqlite3")
        def counts():
            return {k: len(v) for k,v in warehouse.history.items() if v}
        run_batches(manifest, warehouse, batches, counts)
        self.assertEqual(len(warehouse.jobs), 3)
        self.assertEqual(sum(counts().values()), 1050)
        run_batches(manifest, warehouse, batches, counts)
        self.assertEqual(len(warehouse.jobs), 3)

    def test_order_drift_stops(self):
        plan = plan_inputs(self.customers, self.orders)
        files = fixture_content(plan)
        persist_batches(self.root, files, order_fingerprint(self.orders))
        with self.assertRaisesRegex(ValueError, "order input changed"):
            persist_batches(self.root, files, "different")

    def test_duplicate_order_rejected(self):
        with self.assertRaisesRegex(ValueError, "Duplicate order"):
            plan_inputs(self.customers, self.orders + [self.orders[0]])

    def test_source_order_before_signup_rejected(self):
        bad = [dict(self.orders[0], order_timestamp=T-timedelta(seconds=1))] + self.orders[1:]
        with self.assertRaisesRegex(ValueError, "predates"):
            plan_inputs(self.customers, bad)


if __name__ == "__main__":
    unittest.main()
