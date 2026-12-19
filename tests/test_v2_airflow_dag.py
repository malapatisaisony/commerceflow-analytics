import importlib.util
import unittest

from datetime import timedelta


@unittest.skipUnless(importlib.util.find_spec("airflow"), "Airflow tests require Docker")
class TestV2QualityGate(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from airflow.dag_processing.dagbag import DagBag
        cls.bag = DagBag()
        cls.dag = cls.bag.get_dag("commerceflow_v2_quality_gate")

    def test_dag_import(self):
        self.assertEqual(self.bag.import_errors, {})
        self.assertIsNotNone(self.dag)

    def test_dependencies(self):
        self.assertEqual({task.task_id: task.downstream_task_ids for task in self.dag.tasks}, {
            "incremental_replay": {"inventory_api"}, "inventory_api": {"retention"}, "retention": set(),
        })

    def test_config(self):
        self.assertEqual(type(self.dag.timetable).__name__, "NullTimetable")
        self.assertEqual(self.dag.max_active_runs, 1)
        self.assertFalse(self.dag.catchup)
        for task in self.dag.tasks:
            self.assertEqual(task.retries, 1)
            self.assertEqual(task.retry_delay, timedelta(minutes=1))

    def test_real_offline_task_bodies(self):
        for name in ("incremental_replay", "inventory_api", "retention"):
            with self.subTest(task=name):
                self.dag.get_task(name).python_callable()


if __name__ == "__main__":
    unittest.main()
