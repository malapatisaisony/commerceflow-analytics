
import csv
import re
from pathlib import Path
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Iterator

from .schemas import SCHEMAS, Field, get_schema


PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data"

DEFAULT_BATCH_SIZE = 1000


class IngestionError(Exception):
    """Raised when a dataset cannot be ingested."""
    pass


def validate_headers(
    dataset_name: str,
    actual_headers: list[str],
) -> None:

    schema = get_schema(dataset_name)

    expected_headers = [
        field.name for field in schema
    ]

    missing_columns = sorted(
        set(expected_headers) - set(actual_headers)
    )

    unexpected_columns = sorted(
        set(actual_headers) - set(expected_headers)
    )

    if len(actual_headers) != len(set(actual_headers)):
        raise IngestionError(
            f"{dataset_name}: Duplicate column names found."
        )

    if missing_columns or unexpected_columns:
        raise IngestionError(
            f"{dataset_name}: Schema mismatch. "
            f"Missing columns: {missing_columns}. "
            f"Unexpected columns: {unexpected_columns}."
        )


def convert_value(raw_value: str, field: Field):

    value = raw_value.strip()

    if not value:
        if field.nullable:
            return None

        raise ValueError("Required field is empty.")

    if field.data_type == "STRING":
        return value

    if field.data_type == "INT64":

        if not re.fullmatch(r"[+-]?[0-9]+", value):
            raise ValueError("Invalid integer.")

        number = int(value)

        if not -(2 ** 63) <= number <= (2 ** 63) - 1:
            raise ValueError("Integer outside INT64 range.")

        return number

    if field.data_type == "NUMERIC":

        number = Decimal(value)

        if not number.is_finite():
            raise ValueError("Invalid numeric value.")

        if number.copy_abs() >= Decimal("1e29"):
            raise ValueError("Value outside NUMERIC range.")

        if number.as_tuple().exponent < -9:
            raise ValueError("Too many decimal places.")

        return number

    if field.data_type == "BOOL":

        normalized = value.lower()

        if normalized == "true":
            return True

        if normalized == "false":
            return False

        raise ValueError("Invalid boolean value.")

    if field.data_type == "DATE":

        parsed_date = date.fromisoformat(value)

        if parsed_date.isoformat() != value:
            raise ValueError("Expected YYYY-MM-DD format.")

        return parsed_date

    if field.data_type == "TIMESTAMP":

        if "T" not in value:
            raise ValueError("Invalid timestamp format.")

        timestamp = datetime.fromisoformat(value)

        if timestamp.tzinfo is None:
            timestamp = timestamp.replace(
                tzinfo=timezone.utc
            )

        return timestamp.astimezone(timezone.utc)

    raise ValueError(
        f"Unsupported data type: {field.data_type}"
    )


def validate_row(
    dataset_name: str,
    row: dict,
    line_number: int,
) -> dict:

    schema = get_schema(dataset_name)

    validated_row = {}

    for field in schema:

        try:

            validated_row[field.name] = convert_value(
                row[field.name],
                field,
            )

        except (ValueError, ArithmeticError) as error:

            raise IngestionError(
                f"{dataset_name}: "
                f"Invalid value at CSV line {line_number}, "
                f"column '{field.name}'. "
                f"Expected {field.data_type}. "
                f"{error}"
            ) from error

    return validated_row


def iter_dataset_batches(
    dataset_name: str,
    data_dir: Path = DATA_DIR,
    batch_size: int = DEFAULT_BATCH_SIZE,
) -> Iterator[list[dict]]:

    get_schema(dataset_name)

    if batch_size <= 0:
        raise ValueError(
            "Batch size must be greater than zero."
        )

    file_path = data_dir / f"{dataset_name}.csv"

    if not file_path.is_file():
        raise IngestionError(
            f"Source file not found: {file_path}"
        )

    total_records = 0

    with file_path.open(
        "r",
        encoding="utf-8",
        newline="",
    ) as file:

        reader = csv.DictReader(file, strict=True)

        if reader.fieldnames is None:
            raise IngestionError(
                f"{dataset_name}: CSV header is missing."
            )

        validate_headers(
            dataset_name,
            reader.fieldnames,
        )

        batch = []

        for row in reader:

            if None in row or any(
                value is None
                for value in row.values()
            ):
                raise IngestionError(
                    f"{dataset_name}: Invalid column count "
                    f"at CSV line {reader.line_num}."
                )

            validated_row = validate_row(
                dataset_name,
                row,
                reader.line_num,
            )

            batch.append(validated_row)
            total_records += 1

            if len(batch) == batch_size:

                yield batch

                batch = []

        if batch:
            yield batch

    if total_records == 0:
        raise IngestionError(
            f"{dataset_name}: No data records found."
        )


def read_dataset(
    dataset_name: str,
    data_dir: Path = DATA_DIR,
) -> list[dict]:

    rows = []

    for batch in iter_dataset_batches(
        dataset_name,
        data_dir,
    ):
        rows.extend(batch)

    return rows


def ingest_all(
    data_dir: Path = DATA_DIR,
) -> dict[str, list[dict]]:

    datasets = {}

    for dataset_name in SCHEMAS:

        rows = read_dataset(
            dataset_name,
            data_dir,
        )

        datasets[dataset_name] = rows

        print(
            f"[SUCCESS] {dataset_name}: "
            f"{len(rows):,} records validated"
        )

    return datasets


def main() -> None:

    print("CommerceFlow Batch Ingestion")
    print("-" * 50)

    total_records = 0
    total_batches = 0

    for dataset_name in SCHEMAS:

        dataset_records = 0
        dataset_batches = 0

        for batch in iter_dataset_batches(
            dataset_name,
            batch_size=DEFAULT_BATCH_SIZE,
        ):

            dataset_batches += 1
            dataset_records += len(batch)

        total_records += dataset_records
        total_batches += dataset_batches

        print(
            f"[SUCCESS] {dataset_name}: "
            f"{dataset_records:,} records | "
            f"{dataset_batches} batches"
        )

    print("-" * 50)

    print(f"Datasets validated: {len(SCHEMAS)}")
    print(f"Batch size: {DEFAULT_BATCH_SIZE:,}")
    print(f"Total batches: {total_batches}")
    print(f"Total records: {total_records:,}")

    print("Batch ingestion completed successfully.")


if __name__ == "__main__":
    main()
