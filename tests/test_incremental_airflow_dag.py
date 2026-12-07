import importlib.util
import subprocess
import sys
import unittest

from datetime import timedelta
from pathlib import Path
from unittest.mock import patch


AIRFLOW_AVAILABLE = (
    importlib.util.find_spec("airflow") is not None
)


@unittest.skipUnless(
    AIRFLOW_AVAILABLE,
    "Airflow tests require the Docker environment",
)
class TestIncrementalAirflowDAG(unittest.TestCase):

    @classmethod
    def setUpClass(cls):

        from airflow.dag_processing.dagbag import DagBag

        cls.dagbag = DagBag()

        cls.dag_id = (
            "commerceflow_incremental_pipeline"
        )

        cls.dag = cls.dagbag.get_dag(
            cls.dag_id
        )


    def test_no_import_errors(self):

        self.assertEqual(
            self.dagbag.import_errors,
            {},
        )


    def test_dag_exists(self):

        self.assertIsNotNone(self.dag)

        self.assertEqual(
            self.dag.dag_id,
            self.dag_id,
        )


    def test_expected_tasks(self):

        expected_tasks = {
            "generate_customer_changes",
            "load_customer_changes",
            "verify_customer_history",
        }

        self.assertEqual(
            set(self.dag.task_ids),
            expected_tasks,
        )


    def test_task_dependencies(self):

        expected_dependencies = {
            "generate_customer_changes": {
                "load_customer_changes"
            },

            "load_customer_changes": {
                "verify_customer_history"
            },

            "verify_customer_history": set(),
        }

        for task_id, downstream in (
            expected_dependencies.items()
        ):

            with self.subTest(task=task_id):

                task = self.dag.get_task(
                    task_id
                )

                self.assertEqual(
                    task.downstream_task_ids,
                    downstream,
                )


    def test_schedule_configuration(self):

        self.assertEqual(
            type(self.dag.timetable).__name__,
            "NullTimetable",
        )

        self.assertFalse(
            self.dag.catchup
        )

        self.assertEqual(
            self.dag.max_active_runs,
            1,
        )


    def test_retry_configuration(self):

        for task in self.dag.tasks:

            with self.subTest(
                task=task.task_id
            ):

                self.assertEqual(
                    task.retries,
                    2,
                )

                self.assertEqual(
                    task.retry_delay,
                    timedelta(minutes=1),
                )


    def test_task_execution_commands(self):

        expected_commands = {
            "generate_customer_changes": (
                "src.generate_incremental_data"
            ),

            "load_customer_changes": (
                "src.load_incremental_bigquery"
            ),

            "verify_customer_history": (
                "src.create_incremental_views"
            ),
        }

        for task_id, module in (
            expected_commands.items()
        ):

            with self.subTest(task=task_id):

                task = self.dag.get_task(
                    task_id
                )

                with patch(
                    "subprocess.run"
                ) as mock_run:

                    task.python_callable()

                    mock_run.assert_called_once_with(
                        [
                            sys.executable,
                            "-m",
                            module,
                        ],
                        cwd=Path(
                            "/opt/commerceflow"
                        ),
                        check=True,
                    )


    def test_task_failure_propagates(self):

        for task in self.dag.tasks:

            with self.subTest(
                task=task.task_id
            ):

                with patch(
                    "subprocess.run"
                ) as mock_run:

                    mock_run.side_effect = (
                        subprocess.CalledProcessError(
                            returncode=1,
                            cmd=["python", "-m"],
                        )
                    )

                    with self.assertRaises(
                        subprocess.CalledProcessError
                    ):

                        task.python_callable()

                    mock_run.assert_called_once()


if __name__ == "__main__":

    unittest.main()