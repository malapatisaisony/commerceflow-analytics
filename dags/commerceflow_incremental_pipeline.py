import subprocess
import sys

from datetime import timedelta
from pathlib import Path

import pendulum

from airflow.sdk import dag, task


PROJECT_ROOT = Path("/opt/commerceflow")


def run_python(*arguments: str) -> None:

    subprocess.run(
        [sys.executable, *arguments],
        cwd=PROJECT_ROOT,
        check=True,
    )


@dag(
    dag_id="commerceflow_incremental_pipeline",

    description=(
        "Customer incremental ingestion with "
        "persistent SQLite metadata, BigQuery "
        "append loading and SCD Type 2 modeling"
    ),

    start_date=pendulum.datetime(
        2026, 12, 7,
        tz="UTC",
    ),

    schedule=None,

    catchup=False,

    max_active_runs=1,

    default_args={
        "owner": "commerceflow",
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
    },

    tags=[
        "commerceflow",
        "data-engineering",
        "bigquery",
        "incremental",
        "scd2",
    ],
)
def commerceflow_incremental_pipeline():

    @task
    def generate_customer_changes():

        """
        Generate and validate the immutable
        incremental customer source batch.
        """

        run_python(
            "-m",
            "src.generate_incremental_data",
        )


    @task
    def load_customer_changes():

        """
        Execute incremental BigQuery loading,
        reconcile warehouse contents and commit
        persistent ingestion metadata.
        """

        run_python(
            "-m",
            "src.load_incremental_bigquery",
        )


    @task
    def verify_customer_history():

        """
        Create and verify current-state and
        SCD Type 2 customer views.
        """

        run_python(
            "-m",
            "src.create_incremental_views",
        )


    (
        generate_customer_changes()
        >> load_customer_changes()
        >> verify_customer_history()
    )


commerceflow_incremental_pipeline()