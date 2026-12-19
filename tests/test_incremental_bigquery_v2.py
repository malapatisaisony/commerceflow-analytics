"""Offline SDK contract tests. All network-facing client calls are mocked."""
import unittest
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import Mock

from google.api_core.exceptions import Conflict, NotFound
from google.cloud import bigquery

from src.incremental_bigquery_v2 import BigQueryHistory, CUSTOMER_FIELDS, FIELD_TYPES, MAX_BYTES_BILLED


class TestBigQueryAdapter(unittest.TestCase):
    def setUp(self):
        self.client = Mock(spec=bigquery.Client)
        self.table_id = "commerceflow-analytics.commerceflow_incremental_v2.customers_history"
        self.table = SimpleNamespace(schema=[bigquery.SchemaField(name, kind, mode="REQUIRED")
            for name, kind in zip(CUSTOMER_FIELDS + ("batch_id",), FIELD_TYPES + ("STRING",))],
            table_type="TABLE", location="US", created=datetime(2026, 12, 15, tzinfo=timezone.utc))
        self.client.get_table.return_value = self.table
        self.adapter = BigQueryHistory(self.client, "commerceflow-analytics")
        self.payload = [dict(zip(CUSTOMER_FIELDS, ["a", "A", "B", "a@example.invalid", "2026-01-01",
                                                  "US", "NY", "new", "2026-12-01T00:00:00+00:00"]))]
        self.job = Mock(spec=bigquery.LoadJob)
        self.job.job_id = "job1"
        self.job.destination = bigquery.TableReference.from_string(self.table_id)
        self.job.write_disposition = "WRITE_APPEND"
        self.job.output_rows = 1
        self.client.get_job.return_value = self.job
        self.client.load_table_from_json.return_value = self.job

    def test_current_query_parameterized(self):
        self.client.query.return_value.result.return_value = [{"customer_id": "a"}]
        self.assertEqual(self.adapter.current_rows(["a"]), [{"customer_id": "a"}])
        args, kwargs = self.client.query.call_args
        self.assertIn("IN UNNEST(@keys)", args[0])
        self.assertIn("DENSE_RANK()", args[0])
        self.assertEqual(kwargs["job_config"].maximum_bytes_billed, MAX_BYTES_BILLED)
        self.assertEqual(kwargs["job_config"].query_parameters[0].values, ["a"])

    def test_empty_keys_no_query(self):
        self.assertEqual(self.adapter.current_rows([]), [])
        self.client.query.assert_not_called()

    def test_batch_query_parameterized(self):
        self.client.query.return_value.result.return_value = []
        self.adapter.batch_rows("batch_001")
        args, kwargs = self.client.query.call_args
        self.assertIn("WHERE batch_id = @batch_id", args[0])
        self.assertEqual(kwargs["job_config"].query_parameters[0].value, "batch_001")

    def test_submit_append(self):
        self.client.get_job.side_effect = NotFound("missing")
        self.adapter.append("batch_001", self.payload, "job1")
        args, kwargs = self.client.load_table_from_json.call_args
        self.assertEqual(args[0][0]["batch_id"], "batch_001")
        self.assertNotIn("batch_id", self.payload[0])
        self.assertEqual(args[1], self.table_id)
        self.assertEqual(kwargs["job_id"], "job1")
        self.assertEqual(kwargs["job_config"].write_disposition, "WRITE_APPEND")
        self.assertEqual(kwargs["job_config"].create_disposition, "CREATE_NEVER")
        self.assertEqual(kwargs["job_config"].max_bad_records, 0)
        self.job.result.assert_called_once()

    def test_existing_job_recovery(self):
        self.adapter.append("batch_001", self.payload, "job1")
        self.client.load_table_from_json.assert_not_called()
        self.job.result.assert_called_once()

    def test_conflict_recovery(self):
        self.client.get_job.side_effect = [NotFound("missing"), self.job]
        self.client.load_table_from_json.side_effect = Conflict("duplicate")
        self.adapter.append("batch_001", self.payload, "job1")
        self.assertEqual(self.client.get_job.call_count, 2)
        self.client.load_table_from_json.assert_called_once()

    def test_wrong_job_destination(self):
        self.job.destination = bigquery.TableReference.from_string("other-project.other_dataset.other_table")
        with self.assertRaisesRegex(ValueError, "does not match"):
            self.adapter.append("batch_001", self.payload, "job1")
        self.job.result.assert_not_called()

    def test_terminal_error_propagates(self):
        self.job.result.side_effect = RuntimeError("failed")
        with self.assertRaises(RuntimeError):
            self.adapter.append("batch_001", self.payload, "job1")
        self.client.load_table_from_json.assert_not_called()

    def test_wrong_row_count(self):
        self.job.output_rows = 0
        with self.assertRaisesRegex(ValueError, "row count"):
            self.adapter.append("batch_001", self.payload, "job1")

    def test_recreated_table_rejected(self):
        self.table.created = datetime(2026, 12, 16, tzinfo=timezone.utc)
        with self.assertRaisesRegex(ValueError, "incarnation"):
            self.adapter.current_rows(["a"])
        self.client.query.assert_not_called()

    def test_invalid_schema(self):
        self.table.schema.pop()
        with self.assertRaisesRegex(ValueError, "schema"):
            BigQueryHistory(self.client, "commerceflow-analytics")


if __name__ == "__main__":
    unittest.main()
