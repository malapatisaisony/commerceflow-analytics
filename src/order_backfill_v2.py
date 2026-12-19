"""Immutable, bounded order-date backfills into a dedicated V2 BigQuery table."""
import argparse
import hashlib
import json
import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

from src.incremental_bigquery_v2 import DATASET, MAX_BYTES_BILLED
from src.validate_live_v2 import PROJECT, MARKER, check_billing

ROOT = Path(__file__).resolve().parents[1] / "data" / "v2_order_backfill"
TABLE = f"{PROJECT}.{DATASET}.orders_backfill_v2"
SOURCE = f"{PROJECT}.commerceflow_analytics.fact_orders"
FIELDS = ("order_id", "customer_id", "order_timestamp", "order_date", "order_status",
          "order_total", "gross_collected_amount", "refunded_amount", "net_collected_amount")
TYPES = ("STRING", "STRING", "TIMESTAMP", "DATE", "STRING", "NUMERIC", "NUMERIC", "NUMERIC", "NUMERIC")
MONEY = FIELDS[5:]


@dataclass(frozen=True)
class Window:
    start: date
    end: date

    def __post_init__(self):
        if type(self.start) is not date or type(self.end) is not date or not 0 < (self.end - self.start).days <= 31:
            raise ValueError("Use an exclusive end date 1 to 31 days after the start")

    @property
    def key(self):
        return f"{self.start.isoformat()}__{self.end.isoformat()}"


def canonical(rows, window):
    result = []
    ids = set()
    for source in rows:
        if set(source) != set(FIELDS):
            raise ValueError("Unexpected order fields")
        row = dict(source)
        for name in ("order_id", "customer_id", "order_status"):
            if not isinstance(row[name], str) or not row[name]:
                raise ValueError("Invalid order string field")
        if row["order_id"] in ids:
            raise ValueError("Duplicate order ID")
        ids.add(row["order_id"])
        day = row["order_date"] if isinstance(row["order_date"], date) else date.fromisoformat(row["order_date"])
        ts = row["order_timestamp"]
        if isinstance(ts, str):
            ts = datetime.fromisoformat(ts)
        if not isinstance(ts, datetime) or ts.utcoffset() is None:
            raise ValueError("Order timestamp must be timezone-aware")
        ts = ts.astimezone(timezone.utc)
        if not window.start <= day < window.end or ts.date() != day:
            raise ValueError("Order outside requested UTC date window")
        row["order_date"], row["order_timestamp"] = day.isoformat(), ts.isoformat(timespec="microseconds")
        for key in MONEY:
            value = Decimal(str(row[key]))
            if not value.is_finite() or value != value.quantize(Decimal(".01")):
                raise ValueError("Expected a finite cents-precision financial value")
            row[key] = format(value.quantize(Decimal(".01")), "f")
        result.append(row)
    result.sort(key=lambda row: row["order_id"])
    return json.dumps(result, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def digest(value):
    return hashlib.sha256(value.encode()).hexdigest()


class Ledger:
    def __init__(self, path, warehouse):
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        if path.is_symlink():
            raise ValueError("Unsafe ledger path")
        self.path = path
        self.target = warehouse.target_id
        with self.connect() as conn:
            conn.executescript("""
                CREATE TABLE IF NOT EXISTS target (id TEXT PRIMARY KEY);
                CREATE TABLE IF NOT EXISTS windows (
                    window_id TEXT PRIMARY KEY, start_date TEXT NOT NULL, end_date TEXT NOT NULL,
                    payload TEXT NOT NULL, checksum TEXT NOT NULL, job_id TEXT UNIQUE,
                    row_count INTEGER NOT NULL, status TEXT NOT NULL CHECK(status IN ('PENDING','SUCCESS'))
                );
                CREATE UNIQUE INDEX IF NOT EXISTS one_pending ON windows(status) WHERE status='PENDING';
            """)
            ids = [x[0] for x in conn.execute("SELECT id FROM target")]
            if ids and ids != [self.target]:
                raise RuntimeError("Warehouse incarnation changed. Preserve ledger.")
            if not ids:
                count, _ = warehouse.totals()
                if count:
                    raise RuntimeError("Nonempty warehouse without matching local ledger")
                conn.execute("INSERT INTO target VALUES (?)", (self.target,))

    @contextmanager
    def connect(self):
        conn = sqlite3.connect(self.path, timeout=30)
        conn.row_factory = sqlite3.Row
        try:
            with conn:
                yield conn
        finally:
            conn.close()

    def lookup(self, window):
        with self.connect() as conn:
            row = conn.execute("SELECT * FROM windows WHERE window_id=?", (window.key,)).fetchone()
            return dict(row) if row else None

    def pending(self):
        with self.connect() as conn:
            row = conn.execute("SELECT window_id FROM windows WHERE status='PENDING'").fetchone()
            return row[0] if row else None

    def register(self, window, payload):
        count = len(json.loads(payload))
        checksum = digest(payload)
        job = "cf_backfill_" + digest(json.dumps([self.target, window.key, checksum])) if count else None
        with self.connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            pending = conn.execute("SELECT window_id FROM windows WHERE status='PENDING'").fetchone()
            if pending:
                raise RuntimeError("Recover the pending date window first")
            if conn.execute("SELECT 1 FROM windows WHERE start_date < ? AND end_date > ?",
                            (window.end.isoformat(), window.start.isoformat())).fetchone():
                raise ValueError("Overlapping date window; reuse the exact range or request disjoint dates")
            conn.execute("INSERT INTO windows VALUES (?,?,?,?,?,?,?,'PENDING')",
                         (window.key, window.start.isoformat(), window.end.isoformat(),
                          payload, checksum, job, count))
        return self.lookup(window)

    def complete(self, window, actual):
        with self.connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute("SELECT payload,checksum,row_count FROM windows WHERE window_id=?",
                               (window.key,)).fetchone()
            if row is None or row["payload"] != actual or row["checksum"] != digest(actual) or row["row_count"] != len(json.loads(actual)):
                raise RuntimeError("Backfill payload reconciliation failed")
            conn.execute("UPDATE windows SET status='SUCCESS' WHERE window_id=?", (window.key,))

    def total_committed(self):
        with self.connect() as conn:
            return conn.execute("SELECT COALESCE(SUM(row_count),0) FROM windows WHERE status='SUCCESS'").fetchone()[0]


def process_window(warehouse, ledger, window):
    pending = ledger.pending()
    if pending is not None and pending != window.key:
        raise RuntimeError("Recover the pending date window first")
    payload = canonical(warehouse.source_rows(window), window)
    saved = ledger.lookup(window)
    if saved:
        if (saved["checksum"] != digest(payload) or saved["payload"] != payload
                or saved["row_count"] != len(json.loads(payload))):
            raise RuntimeError("Original source window changed or persisted plan is corrupt")
    else:
        if warehouse.window_rows(window):
            raise RuntimeError("Unregistered warehouse window")
        saved = ledger.register(window, payload)
    actual = canonical(warehouse.window_rows(window), window)
    replay = saved["status"] == "SUCCESS"
    # Recover an incomplete submission only using the persisted immutable payload/job ID.
    if not replay and actual == "[]" and saved["row_count"]:
        warehouse.append(window, json.loads(saved["payload"]), saved["job_id"])
        actual = canonical(warehouse.window_rows(window), window)
    total, unique = warehouse.totals()
    expected_total = ledger.total_committed() + (0 if replay else saved["row_count"])
    if total != expected_total or total != unique:
        raise RuntimeError("Unexpected warehouse total, duplicate order IDs, or pending external writes")
    ledger.complete(window, actual)
    status = "REPLAY" if replay else "LOADED" if saved["row_count"] else "NOOP"
    print(f"{window.key}: {status}; {saved['row_count']} rows; warehouse total {total}")
    return status, saved["row_count"], saved["job_id"]


class BigQueryOrders:
    def __init__(self, client, bq, missing, conflict, path):
        self.client, self.bq, self.missing, self.conflict = client, bq, missing, conflict
        dataset = client.get_dataset(f"{PROJECT}.{DATASET}")
        if dataset.location != "US" or dataset.labels.get("commerceflow") != MARKER["commerceflow"]:
            raise RuntimeError("Not the dedicated V2 dataset")
        try:
            table = client.get_table(TABLE)
        except missing:
            if path.exists():
                raise RuntimeError("Backfill table disappeared. Do not reset metadata.")
            table = bq.Table(TABLE, schema=[bq.SchemaField(n, t, mode="REQUIRED")
                for n, t in zip(FIELDS + ("window_id",), TYPES + ("STRING",))])
            table.labels = {"commerceflow": "v2-backfill"}
            table.expires = datetime.now(timezone.utc) + timedelta(days=59)
            try:
                client.create_table(table)
            except conflict:
                pass
            table = client.get_table(TABLE)
        if (table.labels.get("commerceflow") != "v2-backfill" or table.table_type != "TABLE"
                or table.location != "US" or table.created is None
                or {f.name:(f.field_type, f.mode) for f in table.schema}
                  != {n:(t,"REQUIRED") for n,t in zip(FIELDS + ("window_id",), TYPES + ("STRING",))}
                or table.time_partitioning is not None):
            raise RuntimeError("Unexpected backfill target")
        self.created = table.created
        self.target_id = f"{TABLE}|{table.created.isoformat()}"

    def guard(self):
        if self.client.get_table(TABLE).created != self.created:
            raise RuntimeError("Backfill target incarnation changed")

    def query(self, sql, params=()):
        self.guard()
        config = self.bq.QueryJobConfig(query_parameters=list(params), maximum_bytes_billed=MAX_BYTES_BILLED,
                                       use_legacy_sql=False)
        return [dict(row) for row in self.client.query(sql, job_config=config, location="US", project=PROJECT).result()]

    def source_rows(self, window):
        params = [self.bq.ScalarQueryParameter("start", "DATE", window.start),
                  self.bq.ScalarQueryParameter("end", "DATE", window.end)]
        return self.query(f"SELECT {', '.join(FIELDS)} FROM `{SOURCE}` WHERE order_date >= @start AND order_date < @end", params)

    def window_rows(self, window):
        return self.query(f"SELECT {', '.join(FIELDS)} FROM `{TABLE}` WHERE window_id = @window",
                          [self.bq.ScalarQueryParameter("window", "STRING", window.key)])

    def totals(self):
        row = self.query(f"SELECT COUNT(*) AS n, COUNT(DISTINCT order_id) AS distinct_n FROM `{TABLE}`")[0]
        return row["n"], row["distinct_n"]

    def append(self, window, rows, job_id):
        self.guard()
        try:
            job = self.client.get_job(job_id, project=PROJECT, location="US")
        except self.missing:
            config = self.bq.LoadJobConfig(write_disposition="WRITE_APPEND", create_disposition="CREATE_NEVER",
                schema=[self.bq.SchemaField(n,t,mode="REQUIRED") for n,t in zip(FIELDS+("window_id",), TYPES+("STRING",))],
                max_bad_records=0, ignore_unknown_values=False, autodetect=False)
            try:
                job = self.client.load_table_from_json([dict(r, window_id=window.key) for r in rows],
                    TABLE, job_config=config, job_id=job_id, project=PROJECT, location="US")
            except self.conflict:
                job = self.client.get_job(job_id, project=PROJECT, location="US")
        if (not isinstance(job, self.bq.LoadJob) or job.job_id != job_id
                or job.destination != self.bq.TableReference.from_string(TABLE) or job.write_disposition != "WRITE_APPEND"):
            raise RuntimeError("Load job contract mismatch")
        job.result()
        if job.output_rows != len(rows):
            raise RuntimeError("Backfill load row count mismatch")
        self.guard()


DEMO = [
    Window(date(2026,11,1),date(2026,11,15)),
    Window(date(2024,5,1),date(2024,5,15)),
    Window(date(2025,6,1),date(2025,6,15)),
]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", type=date.fromisoformat)
    parser.add_argument("--end", type=date.fromisoformat)
    parser.add_argument("--demo", action="store_true", help="load and replay three disjoint out-of-order windows")
    args = parser.parse_args()
    if args.demo and not (args.start or args.end):
        windows = DEMO
    elif not args.demo and args.start and args.end:
        windows = [Window(args.start,args.end)]
    else:
        parser.error("Use --demo or supply both --start and --end")
    check_billing()
    if ROOT.is_symlink():
        raise RuntimeError("Unsafe backfill directory")
    path = ROOT / "ledger.sqlite3"
    if path.is_symlink():
        raise RuntimeError("Unsafe ledger path")
    from google.cloud import bigquery
    from google.api_core.exceptions import Conflict, NotFound
    client = bigquery.Client(project=PROJECT, location="US")
    try:
        warehouse = BigQueryOrders(client, bigquery, NotFound, Conflict, path)
        ledger = Ledger(path, warehouse)
        first = [process_window(warehouse,ledger,window) for window in windows]
        if args.demo:
            before = warehouse.totals()
            class ReplayOnly:
                target_id = warehouse.target_id
                source_rows = staticmethod(warehouse.source_rows)
                window_rows = staticmethod(warehouse.window_rows)
                totals = staticmethod(warehouse.totals)
                @staticmethod
                def append(*args):
                    raise RuntimeError("Replay tried to append")
            replay = [process_window(ReplayOnly(),ledger,window) for window in windows]
            if any(s != "REPLAY" for s,_,_ in replay) or [x[1:] for x in first] != [x[1:] for x in replay] or warehouse.totals() != before:
                raise RuntimeError("Demo replay changed warehouse")
            if before[0] == 0:
                raise RuntimeError("Demo windows had no orders")
            print("LIVE V2 DATE BACKFILL VALIDATION PASSED; zero replay append calls")
    finally:
        client.close()


if __name__ == "__main__":
    main()
