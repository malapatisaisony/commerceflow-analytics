"""Credential-free V2 validation DAG; host orchestrator handles guarded live loads."""
from datetime import timedelta

import pendulum
from airflow.sdk import dag, task


@dag(
    dag_id="commerceflow_v2_quality_gate",
    description="Offline contracts for V2 incremental, paginated API and retention processing",
    start_date=pendulum.datetime(2026, 12, 19, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "commerceflow", "retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["commerceflow", "v2", "offline", "quality"],
)
def quality_gate():
    @task
    def incremental_replay():
        from src.run_v2_pipeline import validate_incremental_contract
        validate_incremental_contract()

    @task
    def inventory_api():
        from src.run_v2_pipeline import validate_inventory_contract
        validate_inventory_contract()

    @task
    def retention():
        from src.run_v2_pipeline import validate_cohort_contract
        validate_cohort_contract()

    incremental_replay() >> inventory_api() >> retention()


quality_gate()
