"""Guarded V2 history integration using the original synthetic V1 baseline facts."""
import argparse
import csv
import hashlib
import json
import io
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

from src.incremental_batches_v2 import discover_batches, read_customer_batch
from src.incremental_bigquery_v2 import (
    ANALYTICS_TABLE, BigQueryHistory, CUSTOMER_FIELDS, DATASET, FIELD_TYPES, MAX_BYTES_BILLED,
)
from src.incremental_manifest_v2 import BatchManifest, encode_value
from src.incremental_runner_v2 import IncrementalRunner
from src.incremental_v2 import index_customers, utc
from src.validate_live_v2 import PROJECT, MARKER, check_billing, snapshot_manifest

ROOT = Path(__file__).resolve().parents[1] / "data" / "v2_analytics_validation"
EXPECTED = dict(zip((f"batch_{i:03d}" for i in range(1, 6)), (1000, 25, 25, 0, 0)))
SEGMENTS = {"new": "regular", "regular": "loyal", "loyal": "new"}
FACT = f"{PROJECT}.commerceflow_analytics.fact_orders"
TARGET = f"{PROJECT}.{DATASET}.{ANALYTICS_TABLE}"


def plan_inputs(customers, orders, *, updates=50):
    by_customer = index_customers(customers)
    if updates <= 0 or updates % 2:
        raise ValueError("Expected a positive even update count")
    order_times = defaultdict(set)
    order_ids = set()
    for order in orders:
        key = order["customer_id"]
        if order["order_id"] in order_ids or key not in by_customer:
            raise ValueError("Duplicate order or unknown customer")
        order_ids.add(order["order_id"])
        ts = utc(order["order_timestamp"])
        if ts < by_customer[key]["updated_at"]:
            raise ValueError("Order predates original customer version")
        order_times[key].add(ts)
    by_key = sorted(by_customer)
    eligible = [key for key in by_key if len(order_times[key]) >= 2
                and sorted(order_times[key])[1] > by_customer[key]["updated_at"]]
    if len(eligible) < updates:
        raise ValueError("Insufficient customers with multiple distinct order times")
    selected = eligible[:updates]
    changed = [
        dict(by_customer[key], customer_segment=SEGMENTS[by_customer[key]["customer_segment"]],
             updated_at=sorted(order_times[key])[1])
        for key in selected
    ]
    return [[by_customer[key] for key in by_key], changed[:updates//2], changed[updates//2:],
            [by_customer[key] for key in selected], []]


def fixture_content(batches):
    files = {}
    for number, rows in enumerate(batches, 1):
        buffer = io.StringIO(newline="")
        writer = csv.DictWriter(buffer, CUSTOMER_FIELDS, lineterminator="\n")
        writer.writeheader()
        for row in rows:
            writer.writerow({key: encode_value(value) if isinstance(value, (datetime,)) else
                             value.isoformat() if hasattr(value, "isoformat") else value
                             for key, value in row.items()})
        files[f"batch_{number:03d}"] = buffer.getvalue().encode("utf-8")
    return files


def order_fingerprint(orders):
    values = sorted((o["order_id"], o["customer_id"], utc(o["order_timestamp"]).isoformat()) for o in orders)
    return hashlib.sha256(json.dumps(values, separators=(",", ":")).encode()).hexdigest()


def persist_batches(root, content, fingerprint):
    root = Path(root)
    if root.is_symlink():
        raise ValueError("Unsafe input root")
    root.mkdir(parents=True, exist_ok=True)
    stamp = root / "orders.sha256"
    if stamp.is_symlink() or (stamp.exists() and stamp.read_text(encoding="utf-8").strip() != fingerprint):
        raise ValueError("Original order input changed")
    if any(p.name.startswith("batch_") and p.name not in content for p in root.iterdir()):
        raise ValueError("Unexpected input batch")
    for name, data in content.items():
        folder, file = root / name, root / name / "customers.csv"
        if folder.is_symlink() or file.is_symlink() or (file.exists() and file.read_bytes() != data):
            raise ValueError(f"Input snapshot changed or is unsafe: {name}")
    for name, data in content.items():
        folder, file = root / name, root / name / "customers.csv"
        folder.mkdir(exist_ok=True)
        if not file.exists():
            with file.open("xb") as stream:
                stream.write(data)
    if not stamp.exists():
        with stamp.open("x", encoding="utf-8") as stream:
            stream.write(fingerprint + "\n")
    return [read_customer_batch(path) for path in discover_batches(root)]


def query(client, bq, sql):
    config = bq.QueryJobConfig(maximum_bytes_billed=MAX_BYTES_BILLED, use_legacy_sql=False)
    return [dict(row) for row in client.query(sql, job_config=config, location="US", project=PROJECT).result()]


def source_inputs(client, bq):
    customers = query(client, bq, f"SELECT {', '.join(CUSTOMER_FIELDS)} FROM `{PROJECT}.commerceflow_raw.customers`")
    orders = query(client, bq, f"SELECT order_id, customer_id, order_timestamp FROM `{FACT}`")
    if (len(customers), len(orders)) != (1000, 3000):
        raise RuntimeError("Expected the verified V1 1,000 customers and 3,000 curated orders")
    return customers, orders


def ensure_table(client, bq, missing, conflict, manifest_path):
    dataset = client.get_dataset(f"{PROJECT}.{DATASET}")
    if dataset.location != "US" or dataset.labels.get("commerceflow") != MARKER["commerceflow"]:
        raise RuntimeError("Not the dedicated V2 dataset")
    for name in ("dim_customers_scd2_analytics_v2", "fact_orders_asof_analytics_v2", "mart_customer_segment_asof_v2"):
        try:
            relation = client.get_table(f"{PROJECT}.{DATASET}.{name}")
        except missing:
            continue
        if relation.table_type != "VIEW":
            raise RuntimeError(f"Refusing to overwrite a non-view: {name}")
    try:
        table = client.get_table(TARGET)
    except missing:
        if manifest_path.exists():
            raise RuntimeError("History disappeared with existing manifest; do not recreate")
        table = bq.Table(TARGET, schema=[
            bq.SchemaField(name, kind, mode="REQUIRED")
            for name, kind in zip(CUSTOMER_FIELDS + ("batch_id",), FIELD_TYPES + ("STRING",))
        ])
        table.labels = {"commerceflow": "v2-analytics"}
        table.expires = datetime.now(timezone.utc) + timedelta(days=59)
        try:
            client.create_table(table)
        except conflict:
            pass
        table = client.get_table(TARGET)
    if table.labels.get("commerceflow") != "v2-analytics":
        raise RuntimeError("Not the designated full analytics history table")


def run_batches(manifest, warehouse, batches, counts):
    runner = IncrementalRunner(manifest, warehouse)
    results = runner.run(batches)
    for r in results:
        print(f"{r.batch_id}: {r.status}, {r.verified_rows} rows")
    expected_counts = {k: v for k, v in EXPECTED.items() if v}
    if {r.batch_id: r.verified_rows for r in results} != EXPECTED or counts() != expected_counts:
        raise RuntimeError("Unexpected history counts")
    snapshot = snapshot_manifest(manifest, runner.target)
    watermark = manifest.watermark(runner.target)
    if (len(snapshot) != 5 or any(r[1] != "SUCCESS" for r in snapshot)
            or sum(r[3] is not None for r in snapshot) != 3):
        raise RuntimeError("Unexpected batch manifest state")
    class ReplayOnly:
        target_id = warehouse.target_id
        is_empty = staticmethod(warehouse.is_empty)
        current_rows = staticmethod(warehouse.current_rows)
        batch_rows = staticmethod(warehouse.batch_rows)
        @staticmethod
        def append(*args):
            raise RuntimeError("Replay attempted append")
    replay = IncrementalRunner(manifest, ReplayOnly()).run(batches)
    if (len(replay) != 5 or any(r.status != "REPLAY" for r in replay)
            or snapshot_manifest(manifest, runner.target) != snapshot
            or manifest.watermark(runner.target) != watermark or counts() != expected_counts):
        raise RuntimeError("Replay changed history or metadata")
    print("PASS: 1,050 history rows; 5 manifests; 5 replays; zero replay append calls")


def expected_attributions(batches, orders):
    versions = defaultdict(list)
    for rows in batches[:3]:
        for row in rows:
            versions[row["customer_id"]].append(row)
    expected = {}
    for order in orders:
        valid = [row for row in versions[order["customer_id"]]
                 if utc(row["updated_at"]) <= utc(order["order_timestamp"])]
        if not valid:
            raise RuntimeError("Unexpected unmatched original order")
        version = max(valid, key=lambda row: row["updated_at"])
        expected[order["order_id"]] = (version["customer_segment"], utc(version["updated_at"]))
    return expected


def verify_facts(client, bq, batches, orders):
    expected = expected_attributions(batches, orders)
    actual_rows = query(client, bq, f"SELECT order_id, customer_segment_asof, customer_valid_from FROM `{PROJECT}.{DATASET}.fact_orders_asof_analytics_v2`")
    actual = {r["order_id"]: (r["customer_segment_asof"], r["customer_valid_from"]) for r in actual_rows}
    if len(actual_rows) != 3000 or actual != expected:
        raise RuntimeError("Python-to-dbt order attribution mismatch")
    print("PASS: all 3,000 curated V1 orders reconcile with independent Python event-time attribution")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--verify-facts", action="store_true")
    args = parser.parse_args()
    check_billing()
    from google.cloud import bigquery
    from google.api_core.exceptions import NotFound, Conflict
    client = bigquery.Client(project=PROJECT, location="US")
    try:
        customers, orders = source_inputs(client, bigquery)
        planned = plan_inputs(customers, orders)
        content = fixture_content(planned)
        fingerprint = order_fingerprint(orders)
        if args.verify_facts:
            if (ROOT / "orders.sha256").read_text(encoding="utf-8").strip() != fingerprint:
                raise RuntimeError("Original order input changed since load")
            for name, data in content.items():
                if (ROOT / name / "customers.csv").read_bytes() != data:
                    raise RuntimeError("V1 input snapshot changed since load")
            verify_facts(client, bigquery, planned, orders)
            return
        batches = persist_batches(ROOT, content, fingerprint)
        manifest_path = ROOT / "manifest.sqlite3"
        if manifest_path.is_symlink():
            raise RuntimeError("Unsafe manifest path")
        ensure_table(client, bigquery, NotFound, Conflict, manifest_path)
        warehouse = BigQueryHistory(client, PROJECT, ANALYTICS_TABLE)
        manifest = BatchManifest(manifest_path)
        def counts():
            return {r["batch_id"]: r["n"] for r in warehouse._query(
                f"SELECT batch_id, COUNT(*) AS n FROM `{TARGET}` GROUP BY batch_id"
            )}
        run_batches(manifest, warehouse, batches, counts)
    finally:
        client.close()


if __name__ == "__main__":
    main()
