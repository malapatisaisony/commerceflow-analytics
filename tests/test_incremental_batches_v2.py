import csv
import hashlib
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from src.incremental_batches_v2 import discover_batches, read_customer_batch


class TestDiscovery(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def add(self, name):
        path = self.root / name
        path.mkdir()
        (path / "customers.csv").write_text("header\n", encoding="utf-8")
        return path

    def test_numeric_discovery(self):
        for name in ("batch_1000", "batch_009", "batch_999", "batch_002"):
            self.add(name)
        (self.root / "notes.txt").touch()
        self.assertEqual([p.name for p in discover_batches(self.root)],
                         ["batch_002", "batch_009", "batch_999", "batch_1000"])

    def test_empty_directory(self):
        self.assertEqual(discover_batches(self.root), [])

    def test_noncanonical_id(self):
        self.add("batch_0001")
        with self.assertRaises(ValueError):
            discover_batches(self.root)

    def test_missing_csv(self):
        (self.root / "batch_001").mkdir()
        with self.assertRaises(ValueError):
            discover_batches(self.root)

    def test_missing_root(self):
        with self.assertRaises(ValueError):
            discover_batches(self.root / "missing")


class TestCustomerCSV(unittest.TestCase):
    fields = ["customer_id", "first_name", "last_name", "email", "signup_date",
              "country", "state", "customer_segment", "updated_at"]
    row = ["CUST-000001", "Test", "Customer", "test@example.invalid", "2026-01-01",
           "United States", "NY", "new", "2026-12-01T00:00:00+00:00"]

    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "batch_001"
        self.path.mkdir()
        self.file = self.path / "customers.csv"

    def write(self, rows, fields=None):
        with self.file.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow(self.fields if fields is None else fields)
            writer.writerows(rows)

    def test_valid_snapshot(self):
        self.write([self.row])
        batch = read_customer_batch(self.path)
        self.assertEqual(batch.checksum, hashlib.sha256(self.file.read_bytes()).hexdigest())
        self.assertEqual(batch.rows[0]["customer_id"], "CUST-000001")
        self.assertIsNotNone(batch.rows[0]["updated_at"].tzinfo)

    def test_header_only(self):
        self.write([])
        self.assertEqual(read_customer_batch(self.path).rows, ())

    def test_duplicate_key(self):
        self.write([self.row, self.row])
        with self.assertRaisesRegex(ValueError, "Duplicate"):
            read_customer_batch(self.path)

    def test_wrong_header(self):
        from src.ingestion import IngestionError
        self.write([], self.fields[:-1])
        with self.assertRaises(IngestionError):
            read_customer_batch(self.path)

    def test_wrong_column_count(self):
        self.write([self.row[:-1]])
        with self.assertRaisesRegex(ValueError, "column count"):
            read_customer_batch(self.path)

    def test_invalid_timestamp(self):
        from src.ingestion import IngestionError
        self.write([self.row[:-1] + ["bad"]])
        with self.assertRaises(IngestionError):
            read_customer_batch(self.path)

    def test_changed_bytes_change_checksum(self):
        self.write([self.row])
        first = read_customer_batch(self.path)
        changed = self.row.copy()
        changed[7] = "loyal"
        self.write([changed])
        self.assertNotEqual(first.checksum, read_customer_batch(self.path).checksum)
