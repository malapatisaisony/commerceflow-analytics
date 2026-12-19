"""Reproducible, opt-in sandbox integration check for the V2 customer runner."""
import argparse
import csv
import io
import json
import shutil
import subprocess
from datetime import datetime, timezone, timedelta
from pathlib import Path

from src.incremental_batches_v2 import discover_batches, read_customer_batch
from src.incremental_bigquery_v2 import BigQueryHistory, CUSTOMER_FIELDS, DATASET, TABLE, FIELD_TYPES
from src.incremental_manifest_v2 import BatchManifest, canonical_payload
from src.incremental_runner_v2 import IncrementalRunner

PROJECT = "commerceflow-analytics"
ROOT = Path(__file__).resolve().parents[1] / "data" / "v2_live_validation"
MARKER = {"commerceflow": "v2-validation"}
EXPECTED = {"batch_001": 2, "batch_002": 1, "batch_003": 2, "batch_004": 0, "batch_005": 0}
T1 = "2026-12-01T00:00:00+00:00"
T2 = "2026-12-02T00:00:00+00:00"
T3 = "2026-12-03T00:00:00+00:00"


def require_unlinked_billing(info):
    if (info.get("projectId") != PROJECT or info.get("billingEnabled") is not False
            or info.get("billingAccountName")):
        raise RuntimeError("Billing is enabled, linked, or unverified. No BigQuery writes allowed.")
    print("PASS: target project billing disabled and no billing account linked")


def check_billing():
    """Use the active gcloud CLI account for a fresh project-level billing check."""
    gcloud = shutil.which("gcloud") or shutil.which("gcloud.cmd")
    if not gcloud:
        raise RuntimeError("Google Cloud CLI not found. No BigQuery writes allowed.")
    result = subprocess.run(
        [gcloud, "billing", "projects", "describe", PROJECT, "--quiet",
         "--format=json"],
        check=True, capture_output=True, text=True, timeout=60,
    )
    info = json.loads(result.stdout)
    if not isinstance(info, dict):
        raise RuntimeError("Unexpected billing response. No BigQuery writes allowed.")
    require_unlinked_billing(info)


def row(key, timestamp, segment="new"):
    return (key, "Synthetic", "Customer", key + "@example.invalid", "2026-01-01",
            "United States", "NY", segment, timestamp)


def fixture_bytes():
    a, b, c = ("V2-DEMO-A", "V2-DEMO-B", "V2-DEMO-C")
    batches = [
        [row(a, T1), row(b, T1)],
        [row(a, T3, "loyal")],
        [row(b, T2, "regular"), row(c, T1)],
        [row(a, T3, "loyal"), row(b, T1)],
        [],
    ]
    result = {}
    for number, rows in enumerate(batches, 1):
        stream = io.StringIO(newline="")
        writer = csv.writer(stream, lineterminator="\n")
        writer.writerow(CUSTOMER_FIELDS)
        writer.writerows(rows)
        result[f"batch_{number:03d}"] = stream.getvalue().encode("utf-8")
    return result


def prepare_batches(root):
    root = Path(root)
    if root.is_symlink():
        raise ValueError("Unsafe fixture directory")
    root.mkdir(parents=True, exist_ok=True)
    fixtures = fixture_bytes()
    # Reject extra batches or modified inputs before creating new fixtures.
    for entry in root.iterdir():
        if entry.name.startswith("batch_") and entry.name not in fixtures:
            raise ValueError(f"Unexpected fixture directory: {entry.name}")
    for batch_id, data in fixtures.items():
        folder = root / batch_id
        file = folder / "customers.csv"
        if folder.is_symlink() or file.is_symlink():
            raise ValueError(f"Unsafe fixture: {batch_id}")
        if file.exists() and file.read_bytes() != data:
            raise ValueError(f"Existing fixture changed: {batch_id}")
    for batch_id, data in fixtures.items():
        folder = root / batch_id
        folder.mkdir(exist_ok=True)
        file = folder / "customers.csv"
        if not file.exists():
            with file.open("xb") as stream:
                stream.write(data)
    return [read_customer_batch(path) for path in discover_batches(root)]


def ensure_target(client, bq, not_found, conflict, manifest_path):
    dataset_id = f"{PROJECT}.{DATASET}"
    table_id = f"{dataset_id}.{TABLE}"
    try:
        dataset = client.get_dataset(dataset_id)
    except not_found:
        if manifest_path.exists():
            raise RuntimeError("Dataset missing but manifest exists. Stop; do not recreate.")
        dataset = bq.Dataset(dataset_id)
        dataset.location = "US"
        dataset.labels = MARKER
        dataset.default_table_expiration_ms = 60 * 24 * 60 * 60 * 1000
        try:
            client.create_dataset(dataset)
        except conflict:
            pass
        dataset = client.get_dataset(dataset_id)
    if dataset.location != "US" or dataset.labels.get("commerceflow") != MARKER["commerceflow"]:
        raise RuntimeError("Existing dataset is not the dedicated V2 validation dataset")
    try:
        table = client.get_table(table_id)
    except not_found:
        if manifest_path.exists():
            raise RuntimeError("Table missing but manifest exists. Stop; do not recreate.")
        table = bq.Table(table_id, schema=[
            bq.SchemaField(name, kind, mode="REQUIRED")
            for name, kind in zip(CUSTOMER_FIELDS + ("batch_id",), FIELD_TYPES + ("STRING",))
        ])
        table.labels = MARKER
        table.expires = datetime.now(timezone.utc) + timedelta(days=59)
        try:
            client.create_table(table)
        except conflict:
            pass
        table = client.get_table(table_id)
    if table.labels.get("commerceflow") != MARKER["commerceflow"]:
        raise RuntimeError("Existing table is not the dedicated V2 validation table")
    return table_id


def snapshot_manifest(manifest, target):
    with manifest.connection() as conn:
        rows = conn.execute(
            "SELECT batch_id,status,row_count,job_id,checksum,payload_digest FROM v2_batches "
            "WHERE target_id=? ORDER BY batch_id", (target,),
        ).fetchall()
        return [tuple(row) for row in rows]


def verify_run(manifest, warehouse, batches, counts):
    runner = IncrementalRunner(manifest, warehouse)
    first = runner.run(batches)
    print("Initial run/resume:")
    for result in first:
        print(f"  {result.batch_id}: {result.status}, {result.verified_rows} verified rows")
    if {r.batch_id: r.verified_rows for r in first} != EXPECTED:
        raise RuntimeError("Unexpected batch row counts")
    if counts() != {key: value for key, value in EXPECTED.items() if value}:
        raise RuntimeError("Unexpected rows or batch IDs in isolated history")
    latest = [batches[1].rows[0], *batches[2].rows]
    keys = [r["customer_id"] for r in latest]
    if canonical_payload(warehouse.current_rows(keys)) != canonical_payload(latest):
        raise RuntimeError("Current customer versions do not match expected values")
    before = snapshot_manifest(manifest, runner.target)
    if (len(before) != 5 or any(row[1] != "SUCCESS" or row[2] != EXPECTED.get(row[0]) for row in before)
            or sum(row[3] is not None for row in before) != 3):
        raise RuntimeError("Unexpected committed manifest")
    watermark = manifest.watermark(runner.target)
    if watermark != datetime.fromisoformat(T3):
        raise RuntimeError("Unexpected committed watermark")
    # A successful replay must not call append at all.
    class ReplayOnly:
        target_id = warehouse.target_id
        is_empty = staticmethod(warehouse.is_empty)
        current_rows = staticmethod(warehouse.current_rows)
        batch_rows = staticmethod(warehouse.batch_rows)

        @staticmethod
        def append(*args, **kwargs):
            raise RuntimeError("Replay attempted an append")

    replay = IncrementalRunner(manifest, ReplayOnly()).run(batches)
    if (len(replay) != 5 or any(r.status != "REPLAY" for r in replay)
            or {r.batch_id: r.verified_rows for r in replay} != EXPECTED):
        raise RuntimeError("Replay did not verify all five batches")
    if (snapshot_manifest(manifest, runner.target) != before or manifest.watermark(runner.target) != watermark
            or counts() != {key: value for key, value in EXPECTED.items() if value}):
        raise RuntimeError("Replay changed history or manifest")
    print("PASS: 5 history rows, 3 distinct current customers, 5 successful manifests")
    print("PASS: 3 nonempty load manifests, 2 no-ops, 5 replays, zero replay append calls")
    print(f"PASS: watermark {watermark.isoformat()}")
    return first, replay


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--live", action="store_true", help="explicitly authorize sandbox-only BigQuery writes")
    if not parser.parse_args().live:
        parser.error("Live execution requires --live; no warehouse calls made.")
    # The CLI checks the project billing status; ADC authenticates warehouse jobs.
    import google.auth
    from google.cloud import bigquery
    from google.api_core.exceptions import Conflict, NotFound

    check_billing()
    credentials, _ = google.auth.default(
        scopes=["https://www.googleapis.com/auth/cloud-platform"], quota_project_id=PROJECT
    )
    print("Preparing five deterministic synthetic CSV batches")
    batches = prepare_batches(ROOT)
    manifest_path = ROOT / "manifest.sqlite3"
    if manifest_path.is_symlink():
        raise RuntimeError("Unsafe manifest path")
    client = bigquery.Client(project=PROJECT, location="US", credentials=credentials)
    try:
        table_id = ensure_target(client, bigquery, NotFound, Conflict, manifest_path)
        print("Target:", table_id)
        warehouse = BigQueryHistory(client, PROJECT)
        manifest = BatchManifest(manifest_path)

        def counts():
            return {r["batch_id"]: r["n"] for r in warehouse._query(
                f"SELECT batch_id, COUNT(*) AS n FROM `{table_id}` GROUP BY batch_id"
            )}

        verify_run(manifest, warehouse, batches, counts)
    finally:
        client.close()
    print("LIVE V2 SANDBOX VALIDATION PASSED")


if __name__ == "__main__":
    main()
