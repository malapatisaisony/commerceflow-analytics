"""Offline scale run of the real V2 planner, manifest and runner with indexed local storage."""
import argparse
import json
import platform
import tempfile
from datetime import date, datetime, timezone
from pathlib import Path
from time import perf_counter

from src.incremental_batches_v2 import CustomerBatch
from src.incremental_manifest_v2 import BatchManifest, canonical_payload, digest
from src.incremental_runner_v2 import IncrementalRunner


class IndexedLocalWarehouse:
    target_id = "offline-benchmark-only"

    def __init__(self):
        self.latest = {}
        self.batches = {}
        self.append_calls = 0

    def is_empty(self):
        return not self.batches

    def current_rows(self, keys):
        return [self.latest[k] for k in keys if k in self.latest]

    def batch_rows(self, batch_id):
        return self.batches.get(batch_id, [])

    def append(self, batch_id, payload, job_id):
        if batch_id in self.batches or not job_id:
            raise ValueError("Unexpected duplicate or unregistered append")
        rows = [dict(row, updated_at=datetime.fromisoformat(row["updated_at"]),
                     signup_date=date.fromisoformat(row["signup_date"])) for row in payload]
        self.batches[batch_id] = rows
        self.latest.update((row["customer_id"], row) for row in rows)
        self.append_calls += 1


def customer(i, updated=False):
    return dict(customer_id=f"BENCH-{i:07d}", first_name="Synthetic", last_name="Customer",
                email=f"bench-{i}@example.invalid", signup_date=date(2025, 1, 1),
                country="United States", state="NY", customer_segment="loyal" if updated else "new",
                updated_at=datetime(2026, 1, 2 if updated else 1, tzinfo=timezone.utc))


def run_benchmark(baseline=100_000, updates=10_000, inserts=5_000, batch_size=10_000):
    if not (0 < updates <= baseline and inserts > 0 and batch_size > 0):
        raise ValueError("Invalid benchmark dimensions")
    batches = []
    def append(rows):
        rows = tuple(rows)
        batches.append(CustomerBatch(f"batch_{len(batches)+1:03d}", digest(canonical_payload(rows)), rows))
    for start in range(0, baseline, batch_size):
        append(customer(i) for i in range(start, min(start + batch_size, baseline)))
    for start in range(0, updates, batch_size):
        append(customer(i, True) for i in range(start, min(start + batch_size, updates)))
    for start in range(baseline, baseline + inserts, batch_size):
        append(customer(i, True) for i in range(start, min(start + batch_size, baseline + inserts)))
    append(customer(i) for i in range(updates))  # stale
    append(customer(i, True) for i in range(updates))  # unchanged
    warehouse = IndexedLocalWarehouse()
    with tempfile.TemporaryDirectory(prefix="commerceflow-bench-") as root:
        manifest = BatchManifest(Path(root) / "manifest.sqlite")
        runner = IncrementalRunner(manifest, warehouse)
        start = perf_counter()
        outcomes = runner.run(batches)
        first_seconds = perf_counter() - start
        versions = sum(len(rows) for rows in warehouse.batches.values())
        calls = warehouse.append_calls
        expected_versions = baseline + updates + inserts
        if (versions != expected_versions or len(warehouse.latest) != baseline + inserts
                or sum(o.verified_rows for o in outcomes) != expected_versions
                or [o.status for o in outcomes[-2:]] != ["NOOP", "NOOP"]
                or any(warehouse.latest[f"BENCH-{i:07d}"]["customer_segment"] != "loyal" for i in range(updates))):
            raise RuntimeError("Benchmark initial reconciliation failed")
        start = perf_counter()
        replay = IncrementalRunner(BatchManifest(manifest.path), warehouse).run(batches)
        replay_seconds = perf_counter() - start
        if warehouse.append_calls != calls or any(o.status != "REPLAY" for o in replay):
            raise RuntimeError("Replay unexpectedly appended rows")
        manifest_size = manifest.path.stat().st_size
    return dict(scope="Local Python runner and SQLite manifest; in-memory indexed warehouse, not BigQuery",
                python_version=platform.python_version(), operating_system=platform.system(),
                baseline_customers=baseline, updated_customers=updates, inserted_customers=inserts,
                stale_input_rows=updates, unchanged_input_rows=updates, batch_count=len(batches),
                history_versions=versions, distinct_customers=len(warehouse.latest), append_calls=calls,
                replay_append_calls=0, manifest_bytes=manifest_size,
                initial_run_seconds=round(first_seconds, 3), exact_replay_seconds=round(replay_seconds, 3),
                initial_versions_per_second=round(versions / max(first_seconds, 1e-9), 1))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    result = run_benchmark()
    payload = json.dumps(result, indent=2, sort_keys=True) + "\n"
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_bytes(payload.encode("utf-8"))
    print(payload)
    print("OFFLINE SCALE AND EXACT REPLAY BENCHMARK PASSED")


if __name__ == "__main__":
    main()
