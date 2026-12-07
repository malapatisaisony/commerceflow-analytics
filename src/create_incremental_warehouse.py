import hashlib
import json

from google.cloud import bigquery
from google.api_core.exceptions import Conflict

from src.schemas import SCHEMAS
from src.ingestion import read_dataset
from src.load_bigquery import serialize_value

from src.create_bigquery_tables import (
    PROJECT_ID,
    LOCATION,
    build_bigquery_schema,
)


INCREMENTAL_DATASET = "commerceflow_incremental"

HISTORY_TABLE = "customers_history"

BASELINE_BATCH_ID = "baseline_000"

EXPECTED_BASELINE_COUNT = 1000

DATASET_ID = (
    f"{PROJECT_ID}.{INCREMENTAL_DATASET}"
)

TABLE_ID = (
    f"{DATASET_ID}.{HISTORY_TABLE}"
)


def build_history_schema():

    return (
        build_bigquery_schema(
            SCHEMAS["customers"]
        )
        + [
            bigquery.SchemaField(
                "batch_id",
                "STRING",
                mode="REQUIRED",
            )
        ]
    )


def schema_signature(schema):

    return [
        (
            field.name,
            field.field_type,
            field.mode,
        )
        for field in schema
    ]


def create_history_table(client):

    dataset = bigquery.Dataset(DATASET_ID)

    dataset.location = LOCATION

    dataset = client.create_dataset(
        dataset,
        exists_ok=True,
    )

    if dataset.location.upper() != LOCATION.upper():

        raise ValueError(
            "Incremental dataset location mismatch."
        )

    print("Dataset ready:", DATASET_ID)

    schema = build_history_schema()

    table = bigquery.Table(
        TABLE_ID,
        schema=schema,
    )

    table.description = (
        "Append-only customer version history "
        "for incremental ingestion."
    )

    table = client.create_table(
        table,
        exists_ok=True,
    )

    if table.table_type != "TABLE":

        raise ValueError(
            "Expected a physical history table."
        )

    if (
        schema_signature(table.schema)
        != schema_signature(schema)
    ):

        raise ValueError(
            "Customer history schema mismatch."
        )

    print("History table ready:", TABLE_ID)

    print("Schema columns:", len(table.schema))

    print("Existing records:", table.num_rows)

    print("Table expiration:", table.expires)

    return table


def prepare_baseline():

    customers = read_dataset("customers")

    if len(customers) != EXPECTED_BASELINE_COUNT:

        raise ValueError(
            "Unexpected baseline customer count."
        )

    customer_ids = {
        row["customer_id"]
        for row in customers
    }

    if len(customer_ids) != len(customers):

        raise ValueError(
            "Duplicate baseline customer IDs."
        )

    customers = sorted(
        customers,
        key=lambda row: row["customer_id"],
    )

    baseline_rows = [
        {
            **customer,
            "batch_id": BASELINE_BATCH_ID,
        }
        for customer in customers
    ]

    payload = [
        {
            key: serialize_value(value)
            for key, value in row.items()
        }
        for row in baseline_rows
    ]

    checksum = hashlib.sha256(
        json.dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
    ).hexdigest()

    return baseline_rows, payload, checksum


def build_baseline_job_id(
    table,
    checksum,
):

    identity = (
        f"{TABLE_ID}|"
        f"{table.created.isoformat()}|"
        f"{checksum}"
    )

    digest = hashlib.sha256(
        identity.encode("utf-8")
    ).hexdigest()

    return f"commerceflow_baseline_{digest}"


def load_baseline(
    client,
    table,
    payload,
    checksum,
):

    if table.num_rows != 0:

        print(
            "History table already contains data."
        )

        print(
            "Skipping baseline upload."
        )

        return

    job_id = build_baseline_job_id(
        table,
        checksum,
    )

    job_config = bigquery.LoadJobConfig(

        schema=build_history_schema(),

        write_disposition=(
            bigquery.WriteDisposition.WRITE_EMPTY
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

    except Conflict:

        print(
            "Existing baseline job detected."
        )

        job = client.get_job(
            job_id,
            location=LOCATION,
        )

    if not isinstance(job, bigquery.LoadJob):

        raise RuntimeError(
            "Unexpected BigQuery job type."
        )

    if job.destination != table.reference:

        raise RuntimeError(
            "Baseline job destination mismatch."
        )

    if (
        job.write_disposition
        != bigquery.WriteDisposition.WRITE_EMPTY
    ):

        raise RuntimeError(
            "Unexpected write disposition."
        )

    job.result()

    if job.output_rows != len(payload):

        raise RuntimeError(
            "Baseline load row count mismatch."
        )

    print("Baseline job completed:", job.job_id)

    print("Loaded records:", job.output_rows)


def verify_baseline(
    client,
    expected_rows,
):

    table = client.get_table(TABLE_ID)

    if table.num_rows != len(expected_rows):

        raise ValueError(
            "History table is not in the expected "
            "baseline-only state. "
            "No existing records were overwritten."
        )

    actual_rows = [
        dict(row.items())
        for row in client.list_rows(table)
    ]

    expected_index = {
        row["customer_id"]: row
        for row in expected_rows
    }

    actual_index = {}

    for row in actual_rows:

        customer_id = row["customer_id"]

        if customer_id in actual_index:

            raise ValueError(
                f"Duplicate baseline ID: {customer_id}"
            )

        actual_index[customer_id] = row

    if actual_index != expected_index:

        raise ValueError(
            "Warehouse baseline contents do not "
            "match the validated source records."
        )

    watermark = max(
        row["updated_at"]
        for row in actual_rows
    )

    print("\nWAREHOUSE VERIFICATION")

    print("-" * 50)

    print(
        f"Historical records: "
        f"{len(actual_rows):,}"
    )

    print(
        f"Unique customers: "
        f"{len(actual_index):,}"
    )

    print("Baseline batch:", BASELINE_BATCH_ID)

    print("Baseline watermark:", watermark)

    print("Source-to-warehouse comparison: PASSED")

    print("Duplicate customer IDs: 0")


def main():

    print("CommerceFlow Incremental Warehouse")

    print("=" * 50)

    baseline_rows, payload, checksum = (
        prepare_baseline()
    )

    print(
        f"Validated baseline customers: "
        f"{len(baseline_rows):,}"
    )

    print("Baseline checksum:", checksum)

    client = bigquery.Client(
        project=PROJECT_ID,
        location=LOCATION,
    )

    table = create_history_table(client)

    load_baseline(
        client,
        table,
        payload,
        checksum,
    )

    verify_baseline(
        client,
        baseline_rows,
    )

    print("\n" + "=" * 50)

    print(
        "Incremental warehouse initialization "
        "completed successfully."
    )


if __name__ == "__main__":
    main()