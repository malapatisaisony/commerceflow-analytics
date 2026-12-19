import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from src.run_v2_pipeline import (
    execute_pipeline, live_commands, validate_cohort_contract, validate_incremental_contract,
    validate_inventory_contract,
)


class PipelineTests(unittest.TestCase):
    def test_ordered_live_plan(self):
        plan = live_commands("dbt")
        self.assertEqual([name for name, _ in plan], [
            "customer_demo", "customer_analytics", "order_backfill", "inventory_api",
            "source_freshness", "dbt_build", "event_time_reconciliation", "cohort_reconciliation",
        ])
        self.assertIn("--live", plan[0][1])
        self.assertIn("--demo", plan[2][1])
        self.assertIn("build", plan[5][1])
        self.assertIn("--verify-facts", plan[6][1])

    def test_journal_success(self):
        order = []
        with tempfile.TemporaryDirectory() as tmp:
            journal = Path(tmp) / "journal.json"
            result = execute_pipeline([("first", lambda: order.append(1)),
                                       ("second", lambda: order.append(2))], journal)
            self.assertEqual(order, [1, 2])
            self.assertEqual(result, json.loads(journal.read_text()))
            self.assertEqual(result["status"], "PASS")

    def test_failure_stops_downstream_stage(self):
        def fail():
            raise RuntimeError("test failure")
        with tempfile.TemporaryDirectory() as tmp, patch("builtins.print"):
            journal = Path(tmp) / "journal.json"
            with self.assertRaises(RuntimeError):
                execute_pipeline([("failure", fail), ("not_run", self.fail)], journal)
            result = json.loads(journal.read_text())
            self.assertEqual(result["status"], "FAILED")
            self.assertEqual([s["name"] for s in result["stages"]], ["failure"])
            self.assertEqual(result["stages"][0]["status"], "FAILED")

    def test_offline_incremental_contract(self):
        validate_incremental_contract()

    def test_offline_inventory_contract(self):
        validate_inventory_contract()

    def test_offline_cohort_contract(self):
        validate_cohort_contract()


if __name__ == "__main__":
    unittest.main()
