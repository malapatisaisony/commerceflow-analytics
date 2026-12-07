import subprocess
import sys

from datetime import timedelta
from pathlib import Path

import pendulum

from airflow.sdk import dag, task


PROJECT_ROOT = Path("/opt/commerceflow")

DBT_EXECUTABLE = "/home/airflow/dbt-venv/bin/dbt"

DBT_PROJECT_DIR = PROJECT_ROOT / "dbt"


def run_python(*arguments: str) -> None:

    subprocess.run(
        [sys.executable, *arguments],
        cwd=PROJECT_ROOT,
        check=True,
    )


@dag(
    dag_id="commerceflow_pipeline",
    description=(
        "End-to-end CommerceFlow ELT pipeline "
        "with BigQuery warehouse loading, "
        "dbt transformations and data quality testing"
    ),
    start_date=pendulum.datetime(
        2026, 12, 5,
        tz="UTC",
    ),
    schedule="0 16 * * *",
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
        "elt",
        "dbt",
    ],
)
def commerceflow_pipeline():

    @task
    def generate_source_data():

        """Generate synthetic e-commerce source data."""

        run_python("src/generate_data.py")

        run_python("src/generate_payments.py")

        run_python("src/generate_events.py")

    @task
    def validate_source_data():

        """Validate source data using schema-driven ingestion."""

        run_python(
            "-m",
            "src.run_ingestion",
            "--batch-size",
            "1000",
        )

    @task
    def create_warehouse_tables():

        """Ensure all required BigQuery raw tables exist."""

        run_python(
            "-m",
            "src.create_bigquery_tables",
        )

    @task
    def load_warehouse():

        """Load validated source data into BigQuery."""

        run_python(
            "-m",
            "src.load_bigquery",
        )

    @task
    def verify_warehouse():

        """Verify BigQuery row counts against source records."""

        from google.cloud import bigquery

        from src.schemas import SCHEMAS

        from src.ingestion import (
            iter_dataset_batches,
        )

        from src.create_bigquery_tables import (
            PROJECT_ID,
            DATASET_ID,
            LOCATION,
        )

        client = bigquery.Client(
            project=PROJECT_ID,
            location=LOCATION,
        )

        total_records = 0

        for dataset_name in SCHEMAS:

            expected_records = sum(
                len(batch)
                for batch in iter_dataset_batches(
                    dataset_name
                )
            )

            table_id = (
                f"{PROJECT_ID}."
                f"{DATASET_ID}."
                f"{dataset_name}"
            )

            table = client.get_table(table_id)

            actual_records = table.num_rows

            if actual_records != expected_records:

                raise ValueError(
                    f"{dataset_name}: "
                    f"Expected {expected_records}, "
                    f"found {actual_records}"
                )

            print(
                f"[SUCCESS] {dataset_name}: "
                f"{actual_records:,} records"
            )

            total_records += actual_records

        print(
            f"Warehouse verification successful: "
            f"{total_records:,} records"
        )

    @task
    def build_dbt_models():

        """Build dbt models and execute data quality tests."""

        print(
            "Starting dbt transformation "
            "and data quality testing..."
        )

        subprocess.run(
            [
                DBT_EXECUTABLE,
                "build",
                "--project-dir",
                str(DBT_PROJECT_DIR),
                "--profiles-dir",
                str(DBT_PROJECT_DIR),
            ],
            cwd=PROJECT_ROOT,
            check=True,
        )

        print(
            "dbt transformations and "
            "data quality tests completed successfully."
        )

    (
        generate_source_data()
        >> validate_source_data()
        >> create_warehouse_tables()
        >> load_warehouse()
        >> verify_warehouse()
        >> build_dbt_models()
    )


commerceflow_pipeline()