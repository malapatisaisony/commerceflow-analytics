import csv
import logging
from pathlib import Path
from tempfile import TemporaryDirectory
from decimal import Decimal
from datetime import date, datetime

from google.cloud import bigquery

from src.schemas import SCHEMAS

from src.ingestion import (
    DATA_DIR,
    DEFAULT_BATCH_SIZE,
    iter_dataset_batches,
)

from src.create_bigquery_tables import (
    PROJECT_ID,
    DATASET_ID,
    LOCATION,
    build_bigquery_schema,
)


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)

logger = logging.getLogger("commerceflow.bigquery")


def serialize_value(value):

    if isinstance(value, Decimal):
        return format(value, "f")

    if isinstance(value, (date, datetime)):
        return value.isoformat()

    if isinstance(value, bool):
        return str(value).lower()

    if value is None:
        return ""

    return value


def prepare_dataset(
    dataset_name: str,
    output_path: Path,
    data_dir: Path = DATA_DIR,
    batch_size: int = DEFAULT_BATCH_SIZE,
) -> int:

    field_names = [
        field.name
        for field in SCHEMAS[dataset_name]
    ]

    total_records = 0

    with output_path.open(
        "w",
        encoding="utf-8",
        newline="",
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=field_names,
        )

        writer.writeheader()

        for batch in iter_dataset_batches(
            dataset_name,
            data_dir,
            batch_size,
        ):

            for row in batch:

                serialized_row = {
                    key: serialize_value(value)
                    for key, value in row.items()
                }

                writer.writerow(serialized_row)

            total_records += len(batch)

    logger.info(
        "event=dataset_prepared dataset=%s records=%d",
        dataset_name,
        total_records,
    )

    return total_records


def load_dataset(
    client: bigquery.Client,
    dataset_name: str,
    file_path: Path,
    expected_records: int,
) -> int:

    table_id = (
        f"{PROJECT_ID}.{DATASET_ID}.{dataset_name}"
    )

    job_config = bigquery.LoadJobConfig(
        schema=build_bigquery_schema(
            SCHEMAS[dataset_name]
        ),
        source_format=bigquery.SourceFormat.CSV,
        skip_leading_rows=1,
        write_disposition=(
            bigquery.WriteDisposition.WRITE_TRUNCATE
        ),
        create_disposition=(
            bigquery.CreateDisposition.CREATE_NEVER
        ),
        max_bad_records=0,
        allow_quoted_newlines=True,
        autodetect=False,
    )

    logger.info(
        "event=load_started dataset=%s table=%s",
        dataset_name,
        table_id,
    )

    with file_path.open("rb") as file:

        job = client.load_table_from_file(
            file,
            table_id,
            job_config=job_config,
            location=LOCATION,
        )

        job.result()

    loaded_records = job.output_rows

    if loaded_records != expected_records:

        raise RuntimeError(
            f"{dataset_name}: Row count mismatch. "
            f"Expected {expected_records}, "
            f"loaded {loaded_records}."
        )

    logger.info(
        "event=load_completed dataset=%s "
        "records=%d job_id=%s",
        dataset_name,
        loaded_records,
        job.job_id,
    )

    return loaded_records


def run_bigquery_load(
    data_dir: Path = DATA_DIR,
    batch_size: int = DEFAULT_BATCH_SIZE,
) -> int:

    total_records = 0
    completed_datasets = 0

    logger.info("event=warehouse_load_started")

    try:

        with TemporaryDirectory() as temp_dir:

            prepared_datasets = {}

            # Validate all datasets before uploading.

            for dataset_name in SCHEMAS:

                file_path = (
                    Path(temp_dir)
                    / f"{dataset_name}.csv"
                )

                expected_records = prepare_dataset(
                    dataset_name,
                    file_path,
                    data_dir,
                    batch_size,
                )

                prepared_datasets[dataset_name] = (
                    file_path,
                    expected_records,
                )

            client = bigquery.Client(
                project=PROJECT_ID,
                location=LOCATION,
            )

            # Load validated datasets into BigQuery.

            for dataset_name, prepared in (
                prepared_datasets.items()
            ):

                file_path, expected_records = prepared

                loaded_records = load_dataset(
                    client,
                    dataset_name,
                    file_path,
                    expected_records,
                )

                total_records += loaded_records
                completed_datasets += 1

        logger.info(
            "event=warehouse_load_completed "
            "status=success datasets=%d records=%d",
            completed_datasets,
            total_records,
        )

        return 0

    except Exception:

        logger.exception(
            "event=warehouse_load_failed "
            "status=failed datasets=%d records=%d",
            completed_datasets,
            total_records,
        )

        return 1


if __name__ == "__main__":
    raise SystemExit(run_bigquery_load())