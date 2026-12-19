"""Run the V2 validation pipeline with fail-fast stages and local run evidence.

Live execution is deliberately restricted to the host with gcloud and ADC.
Airflow invokes the offline contract stages, never the live CLI.
"""
import argparse
import hashlib
import json
import os
import subprocess
import sys
from datetime import date, datetime, timezone
from pathlib import Path
from time import perf_counter
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
MODELS = (
    "dim_customers_scd2_v2", "dim_customers_current_v2", "demo_orders_v2",
    "fact_orders_customer_asof_v2", "dim_customers_scd2_analytics_v2",
    "fact_orders_asof_analytics_v2", "mart_customer_segment_asof_v2",
    "stg_inventory_api_v2", "mart_product_inventory_v2",
    "int_customer_purchase_month_v2", "mart_customer_cohort_retention_v2",
    "mart_monthly_purchase_retention_v2",
)


def timestamp():
    return datetime.now(timezone.utc).isoformat()


def atomic_json(path, payload):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_bytes((json.dumps(payload, indent=2, sort_keys=True) + "\n").encode("utf-8"))
    temporary.replace(path)


def validate_incremental_contract():
    from src.benchmark_incremental_v2 import run_benchmark
    result = run_benchmark(1000, 100, 50, 100)
    if (result["history_versions"], result["distinct_customers"], result["replay_append_calls"]) != (1150, 1050, 0):
        raise RuntimeError("Offline incremental contract failed")
    print("PASS: offline incremental history and exact replay (1,150 versions)")


def validate_inventory_contract():
    from src.catalog_api_v2 import local_api, fetch_inventory
    day = date(2026, 12, 19)
    with local_api(day) as base:
        rows, pages = fetch_inventory(base, day)
        replay, replay_pages = fetch_inventory(base, day)
    if len(rows) != 20 or pages != 3 or rows != replay or replay_pages != pages:
        raise RuntimeError("Offline HTTP contract failed")
    print("PASS: offline paginated inventory API (20 items, three pages, exact replay)")


def validate_cohort_contract():
    from src.cohort_analytics_v2 import compute_cohorts
    rows = [("A", "2025-01-01", True), ("B", "2025-01-02", True),
            ("A", "2025-02-01", True), ("C", "2025-02-03", True),
            ("D", "2025-03-01", False)]
    orders = [dict(customer_id=k, order_date=date.fromisoformat(day), is_purchase=p) for k, day, p in rows]
    activity, cohorts, monthly = compute_cohorts(orders)
    if (len(activity) != 4 or len(cohorts) != 3 or len(monthly) != 2
            or monthly[1]["monthly_retention_rate"] != 0.5
            or monthly[1]["returning_customers"] != 1):
        raise RuntimeError("Offline retention contract failed")
    print("PASS: offline cohort grid and consecutive-month retention")


def verify_all_view_targets():
    from google.api_core.exceptions import NotFound
    from google.cloud import bigquery
    from src.incremental_bigquery_v2 import DATASET
    from src.validate_live_v2 import PROJECT, MARKER, check_billing
    check_billing()
    client = bigquery.Client(project=PROJECT, location="US")
    try:
        dataset = client.get_dataset(f"{PROJECT}.{DATASET}")
        if dataset.location != "US" or any((dataset.labels or {}).get(k) != v for k, v in MARKER.items()):
            raise RuntimeError("Unverified V2 dataset; refusing dbt build")
        for name in MODELS:
            try:
                relation = client.get_table(f"{PROJECT}.{DATASET}.{name}")
            except NotFound:
                continue
            if relation.table_type != "VIEW":
                raise RuntimeError(f"Refusing to replace a non-view relation: {name}")
    finally:
        client.close()
    print("PASS: all twelve dbt V2 view targets guarded")


def verify_dbt_configuration():
    """Fail closed if the known sandbox-only dbt profile or project is edited."""
    expected = {
        "profiles.yml": "f3850f4c3cb518f1dce22c70a2b1000a648ab5fea666f793b102bac4f3a872e4",
        "dbt_project.yml": "620bd14290a2d12c3148d4fb698c57af48a1ee39703a5eed8f66bb1c5e6ca1fb",
    }
    for name, checksum in expected.items():
        content = (ROOT / "dbt_v2" / name).read_text(encoding="utf-8")
        if hashlib.sha256(content.encode("utf-8")).hexdigest() != checksum:
            raise RuntimeError(f"Unexpected dbt configuration: {name}; review before live execution")


def live_commands(dbt):
    python = [sys.executable, "-m"]
    dbt_project = [str(dbt)]
    common = ["--project-dir", str(ROOT / "dbt_v2"), "--profiles-dir", str(ROOT / "dbt_v2"), "--target", "sandbox"]
    return [
        ("customer_demo", python + ["src.validate_live_v2", "--live"]),
        ("customer_analytics", python + ["src.validate_main_analytics_v2"]),
        ("order_backfill", python + ["src.order_backfill_v2", "--demo"]),
        ("inventory_api", python + ["src.catalog_api_v2", "--live"]),
        ("source_freshness", dbt_project + ["source", "freshness", *common, "--select", "source:inventory_api"]),
        ("dbt_build", dbt_project + ["build", *common]),
        ("event_time_reconciliation", python + ["src.validate_main_analytics_v2", "--verify-facts"]),
        ("cohort_reconciliation", python + ["src.cohort_analytics_v2", "--export"]),
    ]


def execute_pipeline(stages, journal, *, clock=perf_counter):
    """Write a durable local status after every stage, stop immediately on failure."""
    report = dict(version=2, started_at=timestamp(), status="RUNNING", stages=[])
    atomic_json(journal, report)
    for name, action in stages:
        start = clock()
        item = dict(name=name, status="RUNNING", started_at=timestamp())
        report["stages"].append(item)
        atomic_json(journal, report)
        print(f"=== V2 STAGE: {name} ===", flush=True)
        try:
            action()
        except Exception as exc:
            item.update(status="FAILED", duration_seconds=round(clock()-start, 3),
                        error_type=type(exc).__name__)
            report.update(status="FAILED", completed_at=timestamp())
            atomic_json(journal, report)
            raise
        item.update(status="PASS", duration_seconds=round(clock()-start, 3))
        atomic_json(journal, report)
    report.update(status="PASS", completed_at=timestamp())
    atomic_json(journal, report)
    return report


def dbt_evidence():
    result = json.loads((ROOT / "dbt_v2/target/run_results.json").read_text(encoding="utf-8"))
    model_results = [r for r in result["results"] if r["unique_id"].startswith("model.")]
    test_results = [r for r in result["results"] if r["unique_id"].startswith("test.")]
    model_names = {r["unique_id"].rsplit(".", 1)[-1] for r in model_results}
    if (len(model_results) != 12 or model_names != set(MODELS)
            or len(test_results) != 79 or any(r["status"] != "success" for r in model_results)
            or any(r["status"] != "pass" for r in test_results)):
        raise RuntimeError("Unexpected dbt run results; expected twelve successful views and 79 passing tests")
    print("PASS: all 12 dbt views and 79 data tests verified from run_results.json")
    return {"dbt_view_models": len(model_results), "dbt_data_tests": len(test_results)}


def run_live(dbt, journal):
    from src.validate_live_v2 import check_billing
    # Do not let a custom environment silently redirect dbt evidence paths.
    if os.environ.get("DBT_TARGET_PATH") or os.environ.get("DBT_LOG_PATH"):
        raise RuntimeError("Remove custom DBT_TARGET_PATH/DBT_LOG_PATH before this guarded run")
    dbt = Path(dbt).resolve()
    if not dbt.is_file():
        raise ValueError("dbt executable not found")
    verify_dbt_configuration()
    evidence = {}
    def make_action(name, command):
        def run():
            check_billing()
            if name == "dbt_build":
                verify_all_view_targets()
            subprocess.run(command, cwd=ROOT, check=True, timeout=900)
            if name == "dbt_build":
                evidence.update(dbt_evidence())
        return run
    stages = [(name, make_action(name, command)) for name, command in live_commands(dbt)]
    result = execute_pipeline(stages, journal)
    evidence.update(status=result["status"], completed_at=result["completed_at"],
                    stages=[{"name": row["name"], "status": row["status"],
                             "duration_seconds": row["duration_seconds"]} for row in result["stages"]],
                    scope="Guarded host V2 sandbox validation; not a production deployment")
    atomic_json(ROOT / "docs/v2-validation-results.json", evidence)
    print("LIVE V2 PIPELINE PASSED")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--live", action="store_true", required=True,
                        help="Explicitly run the billing-disabled sandbox pipeline")
    parser.add_argument("--dbt", required=True, type=Path)
    args = parser.parse_args()
    # These scripts require a single writer. Exclusive local lock prevents
    # overlapping host orchestrator launches; it is not a distributed lock.
    lock = ROOT / "data/v2_pipeline_runs/live.lock"
    lock.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            stream.write(str(os.getpid()))
        journal = lock.parent / f"{uuid4().hex}.json"
        run_live(args.dbt, journal)
    finally:
        lock.unlink()
    print(f"Local run journal: {journal}")


if __name__ == "__main__":
    main()
