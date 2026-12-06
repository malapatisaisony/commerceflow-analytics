
import csv
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from datetime import date, datetime, timezone
from decimal import Decimal

from src.schemas import Field, get_schema

from src.ingestion import (
    IngestionError,
    convert_value,
    validate_headers,
    read_dataset,
    iter_dataset_batches,
)

from src.run_ingestion import run_ingestion


class TestIngestion(unittest.TestCase):

    def setUp(self):
        self.temp_directory = TemporaryDirectory()

        self.addCleanup(
            self.temp_directory.cleanup
        )

        self.data_dir = Path(
            self.temp_directory.name
        )

    def write_test_csv(
        self,
        dataset_name,
        headers,
        rows,
    ):

        file_path = (
            self.data_dir / f"{dataset_name}.csv"
        )

        with file_path.open(
            "w",
            encoding="utf-8",
            newline="",
        ) as file:

            writer = csv.writer(file)

            writer.writerow(headers)
            writer.writerows(rows)

    def create_order_items(self, count=5):

        headers = [
            field.name
            for field in get_schema("order_items")
        ]

        rows = []

        for number in range(1, count + 1):

            rows.append([
                f"ITEM-{number:08d}",
                "ORD-0000001",
                "PROD-0001",
                "2",
                "50.00",
                "5.00",
                "95.00",
            ])

        self.write_test_csv(
            "order_items",
            headers,
            rows,
        )

    def test_valid_data_types(self):

        cases = [
            (
                "CUST-000001",
                "STRING",
                "CUST-000001",
            ),
            ("42", "INT64", 42),
            (
                "99.99",
                "NUMERIC",
                Decimal("99.99"),
            ),
            ("True", "BOOL", True),
            ("False", "BOOL", False),
            (
                "2026-01-01",
                "DATE",
                date(2026, 1, 1),
            ),
            (
                "2026-01-01T12:00:00",
                "TIMESTAMP",
                datetime(
                    2026, 1, 1, 12,
                    tzinfo=timezone.utc,
                ),
            ),
        ]

        for raw, data_type, expected in cases:

            with self.subTest(data_type=data_type):

                actual = convert_value(
                    raw,
                    Field("test_field", data_type),
                )

                self.assertEqual(actual, expected)

                self.assertIs(
                    type(actual),
                    type(expected),
                )

    def test_nullable_and_required_fields(self):

        nullable_field = Field(
            "order_id",
            "STRING",
            nullable=True,
        )

        self.assertIsNone(
            convert_value("", nullable_field)
        )

        required_field = Field(
            "customer_id",
            "STRING",
        )

        with self.assertRaises(ValueError):
            convert_value("", required_field)

    def test_invalid_data_types(self):

        cases = [
            ("abc", "INT64"),
            ("2.5", "INT64"),
            ("9223372036854775808", "INT64"),
            ("abc", "NUMERIC"),
            ("NaN", "NUMERIC"),
            ("Infinity", "NUMERIC"),
            ("1e29", "NUMERIC"),
            ("0.0000000001", "NUMERIC"),
            ("maybe", "BOOL"),
            ("2026-02-30", "DATE"),
            ("invalid", "TIMESTAMP"),
        ]

        for raw, data_type in cases:

            with self.subTest(
                raw=raw,
                data_type=data_type,
            ):

                with self.assertRaises(
                    (ValueError, ArithmeticError)
                ):

                    convert_value(
                        raw,
                        Field("test_field", data_type),
                    )

    def test_schema_mismatch(self):

        with self.assertRaisesRegex(
            IngestionError,
            "Schema mismatch",
        ):

            validate_headers(
                "customers",
                ["customer_id", "unknown_column"],
            )

    def test_duplicate_headers(self):

        with self.assertRaisesRegex(
            IngestionError,
            "Duplicate column names",
        ):

            validate_headers(
                "customers",
                ["customer_id", "customer_id"],
            )

    def test_missing_source_file(self):

        with self.assertRaisesRegex(
            IngestionError,
            "Source file not found",
        ):

            read_dataset(
                "customers",
                self.data_dir,
            )

    def test_empty_dataset(self):

        headers = [
            field.name
            for field in get_schema("customers")
        ]

        self.write_test_csv(
            "customers",
            headers,
            [],
        )

        with self.assertRaisesRegex(
            IngestionError,
            "No data records found",
        ):

            read_dataset(
                "customers",
                self.data_dir,
            )

    def test_invalid_column_count(self):

        headers = [
            field.name
            for field in get_schema("order_items")
        ]

        self.write_test_csv(
            "order_items",
            headers,
            [["ITEM-00000001", "ORD-0000001"]],
        )

        with self.assertRaisesRegex(
            IngestionError,
            "Invalid column count",
        ):

            read_dataset(
                "order_items",
                self.data_dir,
            )

    def test_batch_processing(self):

        self.create_order_items(count=5)

        batches = list(
            iter_dataset_batches(
                "order_items",
                self.data_dir,
                batch_size=2,
            )
        )

        self.assertEqual(
            [len(batch) for batch in batches],
            [2, 2, 1],
        )

        self.assertEqual(
            sum(len(batch) for batch in batches),
            5,
        )

    def test_invalid_batch_size(self):

        self.create_order_items()

        with self.assertRaisesRegex(
            ValueError,
            "Batch size must be greater than zero",
        ):

            list(
                iter_dataset_batches(
                    "order_items",
                    self.data_dir,
                    batch_size=0,
                )
            )

    def test_invalid_row_error_context(self):

        headers = [
            field.name
            for field in get_schema("order_items")
        ]

        self.write_test_csv(
            "order_items",
            headers,
            [[
                "ITEM-00000001",
                "ORD-0000001",
                "PROD-0001",
                "abc",
                "50.00",
                "5.00",
                "95.00",
            ]],
        )

        with self.assertRaises(IngestionError) as error:

            read_dataset(
                "order_items",
                self.data_dir,
            )

        message = str(error.exception)

        self.assertIn("order_items", message)
        self.assertIn("quantity", message)
        self.assertIn("CSV line 2", message)
        self.assertIn("INT64", message)

    def test_pipeline_failure_exit_code(self):

        with self.assertLogs(
            "commerceflow.ingestion",
            level="ERROR",
        ) as logs:

            exit_code = run_ingestion(
                data_dir=self.data_dir,
                batch_size=1000,
            )

        self.assertEqual(exit_code, 1)

        self.assertTrue(
            any(
                "event=pipeline_failed" in message
                for message in logs.output
            )
        )


if __name__ == "__main__":
    unittest.main()
