import hashlib
import json

from google.cloud import bigquery
from google.api_core.exceptions import Conflict, NotFound

from src.ingestion import DATA_DIR, read_dataset
from src.incremental_processing import detect_changes
from src.incremental_metadata import MetadataStore
from src.load_bigquery import serialize_value

from src.create_bigquery_tables import (
    PROJECT_ID,
    LOCATION,
)

from src.create_incremental_warehouse import (
    TABLE_ID,
    build_history_schema,
    schema_signature,
    prepare_baseline,
)


BATCH_ID = "batch_001"

BATCH_DIRECTORY = (
    DATA_DIR / "incremental" / BATCH_ID
)


def calculate_checksum(payload: bytes) -> str:

    return hashlib.sha256(payload).hexdigest()


def index_history(rows: list[dict]) -> dict:

    indexed = {}

    for row in rows:

        version_key = (
            row["customer_id"],
            row["updated_at"],
        )

        if version_key in indexed:

            raise ValueError(
                f"Duplicate historical version: "
                f"{version_key}"
            )

        indexed[version_key] = row

    return indexed


def read_history(client, original_table):

    table = client.get_table(TABLE_ID)

    if table.created != original_table.created:

        raise RuntimeError(
            "History table was replaced during "
            "incremental processing."
        )

    rows = [
        dict(row.items())
        for row in client.list_rows(table)
    ]

    if len(rows) != table.num_rows:

        raise RuntimeError(
            "Warehouse metadata row count mismatch."
        )

    return index_history(rows)


def prepare_incremental_batch():

    baseline_rows, _, _ = prepare_baseline()

    baseline_customers = [
        {
            key: value
            for key, value in row.items()
            if key != "batch_id"
        }
        for row in baseline_rows
    ]

    source_path = (
        BATCH_DIRECTORY / "customers.csv"
    )

    source_bytes = source_path.read_bytes()

    checksum = calculate_checksum(
        source_bytes
    )

    incoming_rows = read_dataset(
        "customers",
        data_dir=BATCH_DIRECTORY,
    )

    if source_path.read_bytes() != source_bytes:

        raise RuntimeError(
            "Incremental source changed "
            "during validation."
        )

    result = detect_changes(
        existing_records=baseline_customers,
        incoming_records=incoming_rows,
        primary_key="customer_id",
        timestamp_field="updated_at",
    )

    if (
        result.previous_watermark is None
        or result.candidate_watermark is None
    ):

        raise ValueError(
            "Missing incremental watermark."
        )

    if (
        len(result.inserts) != 10
        or len(result.updates) != 5
    ):

        raise ValueError(
            "Unexpected changes for batch_001."
        )

    change_rows = [
        {
            **row,
            "batch_id": BATCH_ID,
        }
        for row in result.records_to_load
    ]

    payload = [
        {
            key: serialize_value(value)
            for key, value in row.items()
        }
        for row in change_rows
    ]

    return (
        baseline_rows,
        change_rows,
        payload,
        checksum,
        result,
    )


def build_job_id(
    target_id,
    checksum,
    payload,
):

    identity = {
        "target_id": target_id,
        "batch_id": BATCH_ID,
        "source_checksum": checksum,
        "payload": payload,
    }

    digest = calculate_checksum(
        json.dumps(
            identity,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
    )

    return f"commerceflow_incremental_{digest}"


def get_or_submit_job(
    client,
    table,
    payload,
    job_id,
    allow_submission,
):

    try:

        job = client.get_job(
            job_id,
            location=LOCATION,
        )

        print(
            "Existing BigQuery job recovered:",
            job_id,
        )

    except NotFound:

        if not allow_submission:

            raise RuntimeError(
                "Incremental rows already exist, "
                "but the original job could not "
                "be recovered. Manual reconciliation "
                "is required."
            )

        job_config = bigquery.LoadJobConfig(

            schema=build_history_schema(),

            write_disposition=(
                bigquery.WriteDisposition.WRITE_APPEND
            ),

            create_disposition=(
                bigquery.CreateDisposition.CREATE_NEVER
            ),

            max_bad_records=0,

            autodetect=False,
        )

        try:

            job = client.load_table_from_json(
                payload,
                TABLE_ID,
                job_config=job_config,
                job_id=job_id,
                location=LOCATION,
            )

            print(
                "Incremental load submitted:",
                job_id,
            )

        except Conflict:

            print(
                "Duplicate job submission detected."
            )

            job = client.get_job(
                job_id,
                location=LOCATION,
            )

    if not isinstance(job, bigquery.LoadJob):

        raise RuntimeError(
            "Unexpected BigQuery job type."
        )

    if job.job_id != job_id:

        raise RuntimeError(
            "Unexpected BigQuery job identifier."
        )

    if job.destination != table.reference:

        raise RuntimeError(
            "BigQuery job destination mismatch."
        )

    if (
        job.write_disposition
        != bigquery.WriteDisposition.WRITE_APPEND
    ):

        raise RuntimeError(
            "Unexpected load write disposition."
        )

    try:

        job.result()

    except Exception:

        print(
            "Load not confirmed. Batch remains PENDING."
        )

        print(
            "Watermark has not been advanced."
        )

        raise

    if job.output_rows != len(payload):

        raise RuntimeError(
            f"Load row count mismatch. "
            f"Expected {len(payload)}, "
            f"received {job.output_rows}."
        )

    print(
        "BigQuery job completed:",
        job.job_id,
    )

    print(
        "Records loaded:",
        job.output_rows,
    )

    return job


def verify_final_history(
    client,
    table,
    expected_history,
):

    actual_history = read_history(
        client,
        table,
    )

    if actual_history != expected_history:

        raise RuntimeError(
            "Warehouse contents do not match "
            "expected customer version history."
        )

    customers = {
        row["customer_id"]
        for row in actual_history.values()
    }

    incremental_count = sum(
        row["batch_id"] == BATCH_ID
        for row in actual_history.values()
    )

    print("\nWAREHOUSE VERIFICATION")

    print("-" * 50)

    print(
        f"Historical records: "
        f"{len(actual_history):,}"
    )

    print(
        f"Unique customers: "
        f"{len(customers):,}"
    )

    print(
        f"Incremental records: "
        f"{incremental_count:,}"
    )

    print("Duplicate historical versions: 0")

    print("Warehouse reconciliation: PASSED")

    return actual_history


def main():

    print("CommerceFlow Incremental BigQuery Loader")

    print("=" * 50)

    (
        baseline_rows,
        change_rows,
        payload,
        checksum,
        result,
    ) = prepare_incremental_batch()

    expected_baseline = index_history(
        baseline_rows
    )

    expected_history = index_history(
        baseline_rows + change_rows
    )

    print("Batch ID:", BATCH_ID)

    print("Source checksum:", checksum)

    print(f"Inserts: {len(result.inserts)}")

    print(f"Updates: {len(result.updates)}")

    print(
        f"Records in batch: "
        f"{len(change_rows)}"
    )

    client = bigquery.Client(
        project=PROJECT_ID,
        location=LOCATION,
    )

    table = client.get_table(TABLE_ID)

    if table.table_type != "TABLE":

        raise RuntimeError(
            "Expected a physical history table."
        )

    if (
        schema_signature(table.schema)
        != schema_signature(
            build_history_schema()
        )
    ):

        raise RuntimeError(
            "History table schema mismatch."
        )

    # Include table creation time in the identity.
    # A recreated table must not reuse old job IDs
    # or metadata from an expired table.

    target_id = (
        f"{TABLE_ID}|"
        f"{table.created.isoformat()}"
    )

    job_id = build_job_id(
        target_id,
        checksum,
        payload,
    )

    store = MetadataStore()

    existing_batch = store.get_batch(
        target_id,
        BATCH_ID,
    )

    actual_history = read_history(
        client,
        table,
    )

    baseline_only = (
        actual_history == expected_baseline
    )

    batch_already_loaded = (
        actual_history == expected_history
    )

    if (
        not baseline_only
        and not batch_already_loaded
    ):

        raise RuntimeError(
            "Unexpected warehouse history state. "
            "No incremental upload was performed."
        )

    if (
        batch_already_loaded
        and existing_batch is None
    ):

        raise RuntimeError(
            "Warehouse contains the incremental batch "
            "but local metadata is missing. "
            "Restore or reconcile metadata before "
            "continuing."
        )

    if (
        existing_batch is not None
        and existing_batch["status"] == "SUCCESS"
        and not batch_already_loaded
    ):

        raise RuntimeError(
            "Completed metadata does not match "
            "warehouse contents."
        )

    store.initialize_dataset(
        target_id,
        result.previous_watermark,
    )

    print("\nMETADATA REGISTRATION")

    print("-" * 50)

    print(
        "Stored watermark:",
        store.get_watermark(target_id),
    )

    status = store.register_batch(
        target_id=target_id,
        batch_id=BATCH_ID,
        checksum=checksum,
        job_id=job_id,
        record_count=len(payload),
        previous_watermark=(
            result.previous_watermark
        ),
        candidate_watermark=(
            result.candidate_watermark
        ),
    )

    print("Batch status:", status)

    if status == "SUCCESS":

        print(
            "Batch already completed. "
            "Skipping BigQuery upload."
        )

        verify_final_history(
            client,
            table,
            expected_history,
        )

        if (
            store.get_watermark(target_id)
            != result.candidate_watermark
        ):

            raise RuntimeError(
                "Completed watermark mismatch."
            )

        print("Records uploaded this run: 0")

        print("\n" + "=" * 50)

        print("Incremental replay completed successfully.")

        return

    print("\nBIGQUERY INCREMENTAL LOAD")

    print("-" * 50)

    job = get_or_submit_job(
        client=client,
        table=table,
        payload=payload,
        job_id=job_id,
        allow_submission=baseline_only,
    )

    verify_final_history(
        client,
        table,
        expected_history,
    )

    # Advance the watermark only after the
    # load job and warehouse contents are verified.

    store.complete_batch(
        target_id=target_id,
        batch_id=BATCH_ID,
        job_id=job.job_id,
        verified_rows=job.output_rows,
    )

    completed_batch = store.get_batch(
        target_id,
        BATCH_ID,
    )

    print("\nMETADATA COMPLETION")

    print("-" * 50)

    print(
        "Batch status:",
        completed_batch["status"],
    )

    print(
        "Committed watermark:",
        store.get_watermark(target_id),
    )

    print(
        "Metadata database:",
        store.db_path,
    )

    print("\n" + "=" * 50)

    print(
        "Incremental BigQuery loading "
        "completed successfully."
    )


if __name__ == "__main__":
    main()