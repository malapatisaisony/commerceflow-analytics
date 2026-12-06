
import argparse
import csv
import logging
import time
from pathlib import Path
from datetime import datetime, timezone
from uuid import uuid4

from .ingestion import (
    DATA_DIR,
    DEFAULT_BATCH_SIZE,
    IngestionError,
    iter_dataset_batches,
)

from .schemas import SCHEMAS


logging.basicConfig(
    level=logging.INFO,
    format=(
        "%(asctime)s | %(levelname)s | "
        "%(name)s | %(message)s"
    ),
    datefmt="%Y-%m-%d %H:%M:%S",
)

logger = logging.getLogger("commerceflow.ingestion")


def run_ingestion(
    data_dir: Path = DATA_DIR,
    batch_size: int = DEFAULT_BATCH_SIZE,
) -> int:

    run_id = str(uuid4())

    started_at = datetime.now(
        timezone.utc
    ).isoformat()

    pipeline_start = time.perf_counter()

    total_records = 0
    total_batches = 0
    completed_datasets = 0

    if batch_size <= 0:
        logger.error(
            "event=invalid_batch_size batch_size=%d",
            batch_size,
        )
        return 1

    logger.info(
        "event=pipeline_started "
        "run_id=%s started_at=%s batch_size=%d",
        run_id,
        started_at,
        batch_size,
    )

    logger.info(
        "event=source_directory "
        "run_id=%s path=%s",
        run_id,
        data_dir,
    )

    for dataset_name in SCHEMAS:

        dataset_start = time.perf_counter()

        dataset_records = 0
        dataset_batches = 0

        logger.info(
            "event=dataset_started "
            "run_id=%s dataset=%s",
            run_id,
            dataset_name,
        )

        try:

            for batch in iter_dataset_batches(
                dataset_name,
                data_dir,
                batch_size,
            ):

                dataset_batches += 1
                dataset_records += len(batch)

                total_batches += 1
                total_records += len(batch)

                logger.info(
                    "event=batch_completed "
                    "run_id=%s dataset=%s "
                    "batch_number=%d records=%d",
                    run_id,
                    dataset_name,
                    dataset_batches,
                    len(batch),
                )

            completed_datasets += 1

            elapsed = (
                time.perf_counter() - dataset_start
            )

            logger.info(
                "event=dataset_completed "
                "run_id=%s dataset=%s "
                "records=%d batches=%d "
                "duration_seconds=%.3f",
                run_id,
                dataset_name,
                dataset_records,
                dataset_batches,
                elapsed,
            )

        except (
            IngestionError,
            OSError,
            csv.Error,
            UnicodeError,
            ValueError,
        ) as error:

            logger.error(
                "event=dataset_failed "
                "run_id=%s dataset=%s error=%s",
                run_id,
                dataset_name,
                error,
            )

            logger.error(
                "event=pipeline_failed "
                "run_id=%s status=failed "
                "completed_datasets=%d "
                "validated_records=%d batches=%d",
                run_id,
                completed_datasets,
                total_records,
                total_batches,
            )

            return 1

        except Exception:

            logger.exception(
                "event=unexpected_error "
                "run_id=%s dataset=%s",
                run_id,
                dataset_name,
            )

            logger.error(
                "event=pipeline_failed "
                "run_id=%s status=failed",
                run_id,
            )

            return 1

    total_duration = (
        time.perf_counter() - pipeline_start
    )

    completed_at = datetime.now(
        timezone.utc
    ).isoformat()

    logger.info(
        "event=pipeline_completed "
        "run_id=%s status=success "
        "datasets=%d records=%d batches=%d "
        "duration_seconds=%.3f completed_at=%s",
        run_id,
        completed_datasets,
        total_records,
        total_batches,
        total_duration,
        completed_at,
    )

    return 0


def main() -> int:

    parser = argparse.ArgumentParser(
        description="CommerceFlow batch ingestion runner"
    )

    parser.add_argument(
        "--data-dir",
        type=Path,
        default=DATA_DIR,
        help="Directory containing source CSV files",
    )

    parser.add_argument(
        "--batch-size",
        type=int,
        default=DEFAULT_BATCH_SIZE,
        help="Maximum number of records per batch",
    )

    args = parser.parse_args()

    return run_ingestion(
        data_dir=args.data_dir,
        batch_size=args.batch_size,
    )


if __name__ == "__main__":
    raise SystemExit(main())
