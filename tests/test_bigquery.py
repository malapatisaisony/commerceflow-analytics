import unittest

from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import MagicMock, patch

from src.schemas import SCHEMAS

from src.ingestion import IngestionError

from src.create_bigquery_tables import (
    build_bigquery_schema,
)

from src.load_bigquery import (
    serialize_value,
    prepare_dataset,
    load_dataset,
    run_bigquery_load,
)


class TestBigQuerySchema(unittest.TestCase):

    def test_schema_column_count(self):

        for dataset_name, fields in SCHEMAS.items():

            with self.subTest(dataset=dataset_name):

                schema = build_bigquery_schema(fields)

                self.assertEqual(
                    len(schema),
                    len(fields),
                )

    def test_nullable_fields(self):

        schema = build_bigquery_schema(
            SCHEMAS["events"]
        )

        modes = {
            field.name: field.mode
            for field in schema
        }

        self.assertEqual(
            modes["product_id"],
            "NULLABLE",
        )

        self.assertEqual(
            modes["order_id"],
            "NULLABLE",
        )

        self.assertEqual(
            modes["event_id"],
            "REQUIRED",
        )

    def test_data_type_mapping(self):

        schema = build_bigquery_schema(
            SCHEMAS["order_items"]
        )

        types = {
            field.name: field.field_type
            for field in schema
        }

        self.assertEqual(
            types["quantity"],
            "INTEGER",
        )

        self.assertEqual(
            types["unit_price"],
            "NUMERIC",
        )


class TestSerialization(unittest.TestCase):

    def test_decimal_serialization(self):

        self.assertEqual(
            serialize_value(Decimal("19.99")),
            "19.99",
        )

    def test_date_serialization(self):

        self.assertEqual(
            serialize_value(date(2026, 1, 1)),
            "2026-01-01",
        )

    def test_timestamp_serialization(self):

        timestamp = datetime(
            2026, 1, 1,
            tzinfo=timezone.utc,
        )

        self.assertEqual(
            serialize_value(timestamp),
            "2026-01-01T00:00:00+00:00",
        )

    def test_boolean_serialization(self):

        self.assertEqual(
            serialize_value(True),
            "true",
        )

        self.assertEqual(
            serialize_value(False),
            "false",
        )

    def test_null_serialization(self):

        self.assertEqual(
            serialize_value(None),
            "",
        )


class TestDatasetPreparation(unittest.TestCase):

    def test_prepare_valid_dataset(self):

        with TemporaryDirectory() as temp_dir:

            directory = Path(temp_dir)

            source = directory / "products.csv"
            output = directory / "validated.csv"

            source.write_text(
                "product_id,product_name,category,"
                "brand,unit_price,is_active,"
                "created_at,updated_at\n"
                "P001,Test Product,Electronics,"
                "Test Brand,19.99,true,"
                "2026-01-01T00:00:00,"
                "2026-01-01T00:00:00\n",
                encoding="utf-8",
            )

            records = prepare_dataset(
                "products",
                output,
                data_dir=directory,
            )

            self.assertEqual(records, 1)
            self.assertTrue(output.exists())

            content = output.read_text(
                encoding="utf-8"
            )

            self.assertIn("19.99", content)
            self.assertIn("true", content)

    def test_missing_source_file(self):

        with TemporaryDirectory() as temp_dir:

            directory = Path(temp_dir)

            with self.assertRaises(IngestionError):

                prepare_dataset(
                    "customers",
                    directory / "validated.csv",
                    data_dir=directory,
                )


class TestBigQueryLoading(unittest.TestCase):

    def test_successful_load(self):

        client = MagicMock()

        job = client.load_table_from_file.return_value

        job.output_rows = 10
        job.job_id = "test-job-001"

        with TemporaryDirectory() as temp_dir:

            file_path = Path(temp_dir) / "customers.csv"

            file_path.write_text(
                "test data\n",
                encoding="utf-8",
            )

            records = load_dataset(
                client,
                "customers",
                file_path,
                expected_records=10,
            )

        self.assertEqual(records, 10)

        job.result.assert_called_once()

        client.load_table_from_file.assert_called_once()

        job_config = (
            client.load_table_from_file
            .call_args.kwargs["job_config"]
        )

        self.assertEqual(
            job_config.write_disposition,
            "WRITE_TRUNCATE",
        )

        self.assertEqual(
            job_config.create_disposition,
            "CREATE_NEVER",
        )

        self.assertEqual(
            job_config.max_bad_records,
            0,
        )

    def test_row_count_mismatch(self):

        client = MagicMock()

        job = client.load_table_from_file.return_value

        job.output_rows = 5

        with TemporaryDirectory() as temp_dir:

            file_path = Path(temp_dir) / "customers.csv"

            file_path.write_text(
                "test data\n",
                encoding="utf-8",
            )

            with self.assertRaises(RuntimeError):

                load_dataset(
                    client,
                    "customers",
                    file_path,
                    expected_records=10,
                )

    @patch("src.load_bigquery.bigquery.Client")
    def test_validation_failure_prevents_upload(
        self,
        mock_client,
    ):

        with TemporaryDirectory() as temp_dir:

            with self.assertLogs(
                "commerceflow.bigquery",
                level="ERROR",
            ):

                result = run_bigquery_load(
                    data_dir=Path(temp_dir),
                )

        self.assertEqual(result, 1)

        mock_client.assert_not_called()


if __name__ == "__main__":
    unittest.main()