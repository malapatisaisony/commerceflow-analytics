"""Offline SQL semantics (SQLite compatibility shim), not a BigQuery integration test."""
import csv
import io
import re
import sqlite3
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from src.incremental_bigquery_v2 import CUSTOMER_FIELDS
from src.prepare_dbt_v2 import MODELS, validate_target
from src.validate_live_v2 import MARKER, fixture_bytes

ROOT = Path(__file__).resolve().parents[1] / "dbt_v2"


def timestamp(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc).isoformat()


def render_sql(path):
    sql = path.read_text(encoding="utf-8")
    sql = re.sub(r"\{\{\s*source\('v2_history',\s*'customers_history'\)\s*\}\}", "customers_history", sql)
    sql = re.sub(r"\{\{\s*ref\('([a-z0-9_]+)'\)\s*\}\}", r"\1", sql)
    return re.sub(r"(?i)numeric\s+'([0-9.]+)'", r"\1", sql)


class CountIf:
    def __init__(self):
        self.n = 0

    def step(self, match):
        self.n += bool(match)

    def finalize(self):
        return self.n


class TestHistorySql(unittest.TestCase):
    def setUp(self):
        self.conn = sqlite3.connect(":memory:")
        self.addCleanup(self.conn.close)
        self.conn.create_function("timestamp", 1, timestamp)
        self.conn.create_function("unix_micros", 1,
                                  lambda x: int(datetime.fromisoformat(x).timestamp() * 1_000_000))
        self.conn.create_function("concat", -1, lambda *args: "".join(map(str, args)))
        self.conn.create_aggregate("countif", 1, CountIf)
        fields = CUSTOMER_FIELDS + ("batch_id",)
        self.conn.execute("CREATE TABLE customers_history (" + ", ".join(f"{c} TEXT" for c in fields) + ")")
        fixture = fixture_bytes()
        for batch in ("batch_001", "batch_002", "batch_003"):
            for row in csv.DictReader(io.StringIO(fixture[batch].decode())):
                values = [row[c] for c in CUSTOMER_FIELDS] + [batch]
                self.conn.execute("INSERT INTO customers_history VALUES (" +
                                  ",".join("?" for _ in fields) + ")", values)
        for model in MODELS:
            sql = render_sql(ROOT / "models" / f"{model}.sql")
            self.conn.execute(f"CREATE VIEW {model} AS {sql}")

    def test_all_singular_assertions_pass(self):
        for test in sorted(p for p in (ROOT / "tests").glob("*.sql") if not p.name.startswith("assert_analytics_")):
            with self.subTest(test=test.name):
                self.assertEqual(self.conn.execute(render_sql(test)).fetchall(), [])

    def test_asof_version_boundary(self):
        results = dict(self.conn.execute(
            "SELECT order_id,customer_segment FROM fact_orders_customer_asof_v2"
        ).fetchall())
        self.assertEqual(results, dict(O1=None, O2="new", O3="new", O4="loyal",
                                       O5="regular", O6="new", O7="new", O8=None))

    def test_duplicate_history_fails_quality_check(self):
        self.conn.execute("INSERT INTO customers_history SELECT * FROM customers_history LIMIT 1")
        rows = self.conn.execute(render_sql(ROOT / "tests" / "assert_unique_history_version.sql")).fetchall()
        self.assertTrue(rows)


class Missing(Exception):
    pass


class TestDbtTargetGuard(unittest.TestCase):
    @patch("src.prepare_dbt_v2.BigQueryHistory")
    def test_dedicated_target(self, adapter):
        adapter.return_value.table_id = "project.dataset.customers_history"
        client = MagicMock()
        client.get_dataset.return_value = SimpleNamespace(location="US", labels=MARKER)
        client.get_table.side_effect = [SimpleNamespace(labels=MARKER)] + [Missing] * len(MODELS)
        validate_target(client, Missing)
        self.assertEqual(client.get_table.call_count, len(MODELS) + 1)

    @patch("src.prepare_dbt_v2.BigQueryHistory")
    def test_wrong_dataset_refused(self, adapter):
        client = MagicMock()
        client.get_dataset.return_value = SimpleNamespace(location="US", labels={})
        with self.assertRaises(RuntimeError):
            validate_target(client, Missing)
        adapter.assert_not_called()

    @patch("src.prepare_dbt_v2.BigQueryHistory")
    def test_non_view_refused(self, adapter):
        adapter.return_value.table_id = "project.dataset.customers_history"
        client = MagicMock()
        client.get_dataset.return_value = SimpleNamespace(location="US", labels=MARKER)
        client.get_table.side_effect = [SimpleNamespace(labels=MARKER), SimpleNamespace(table_type="TABLE")]
        with self.assertRaisesRegex(RuntimeError, "non-view"):
            validate_target(client, Missing)


if __name__ == "__main__":
    unittest.main()
