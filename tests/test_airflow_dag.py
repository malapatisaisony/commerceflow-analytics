import unittest

from datetime import timedelta
from importlib.util import find_spec


@unittest.skipUnless(
    find_spec("airflow") is not None,
    "Airflow tests require the Docker environment",
)
class TestCommerceFlowDAG(unittest.TestCase):

    @classmethod
    def setUpClass(cls):

        from airflow.dag_processing.dagbag import DagBag

        cls.dagbag = DagBag()

        cls.dag = cls.dagbag.get_dag(
            dag_id="commerceflow_pipeline"
        )

    def test_no_import_errors(self):

        self.assertEqual(
            self.dagbag.import_errors,
            {},
        )

    def test_dag_exists(self):

        self.assertIsNotNone(self.dag)

    def test_expected_tasks(self):

        expected_tasks = {
            "generate_source_data",
            "validate_source_data",
            "create_warehouse_tables",
            "load_warehouse",
            "verify_warehouse",
        }

        self.assertEqual(
            set(self.dag.task_ids),
            expected_tasks,
        )

    def test_task_dependencies(self):

        expected_dependencies = {
            "generate_source_data": {
                "validate_source_data"
            },
            "validate_source_data": {
                "create_warehouse_tables"
            },
            "create_warehouse_tables": {
                "load_warehouse"
            },
            "load_warehouse": {
                "verify_warehouse"
            },
            "verify_warehouse": set(),
        }

        for task_id, downstream_tasks in (
            expected_dependencies.items()
        ):

            with self.subTest(task=task_id):

                task = self.dag.get_task(task_id)

                self.assertEqual(
                    task.downstream_task_ids,
                    downstream_tasks,
                )

    def test_schedule_configuration(self):

        self.assertEqual(
            self.dag.timetable.expression,
            "0 16 * * *",
        )

        self.assertFalse(self.dag.catchup)

        self.assertEqual(
            self.dag.max_active_runs,
            1,
        )

    def test_retry_configuration(self):

        for task in self.dag.tasks:

            with self.subTest(task=task.task_id):

                self.assertEqual(
                    task.retries,
                    2,
                )

                self.assertEqual(
                    task.retry_delay,
                    timedelta(minutes=1),
                )


if __name__ == "__main__":
    unittest.main(verbosity=2)