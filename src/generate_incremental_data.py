import csv
import hashlib
import io

from datetime import datetime, timedelta, timezone

from src.ingestion import DATA_DIR, read_dataset
from src.schemas import get_schema


INCREMENTAL_DIR = DATA_DIR / "incremental"

BATCH_ID = "batch_001"

BATCH_TIMESTAMP = datetime(
    2026, 12, 1, 12, 0, 0,
    tzinfo=timezone.utc,
)

NEW_CUSTOMER_COUNT = 10

UPDATED_CUSTOMER_COUNT = 5

CUSTOMER_SEGMENTS = {
    "new": "regular",
    "regular": "loyal",
    "loyal": "regular",
}


def generate_new_customers(
    existing_customers: list[dict],
) -> list[dict]:

    max_customer_number = max(
        int(customer["customer_id"].split("-")[-1])
        for customer in existing_customers
    )

    new_customers = []

    for offset in range(1, NEW_CUSTOMER_COUNT + 1):

        customer_number = max_customer_number + offset

        signup_timestamp = (
            BATCH_TIMESTAMP
            + timedelta(minutes=offset)
        )

        customer = {
            "customer_id": (
                f"CUST-{customer_number:06d}"
            ),
            "first_name": "Incremental",
            "last_name": f"Customer{customer_number}",
            "email": (
                f"customer{customer_number}"
                "@example.invalid"
            ),
            "signup_date": signup_timestamp.date(),
            "country": "United States",
            "state": "NY",
            "customer_segment": "new",
            "updated_at": signup_timestamp.isoformat(),
        }

        new_customers.append(customer)

    return new_customers


def generate_customer_updates(
    existing_customers: list[dict],
) -> list[dict]:

    selected_customers = sorted(
        existing_customers,
        key=lambda customer: customer["customer_id"],
    )[:UPDATED_CUSTOMER_COUNT]

    updated_customers = []

    for offset, customer in enumerate(
        selected_customers,
        start=1,
    ):

        updated_customer = customer.copy()

        old_segment = customer["customer_segment"]

        new_segment = CUSTOMER_SEGMENTS[old_segment]

        update_timestamp = (
            BATCH_TIMESTAMP
            + timedelta(hours=1, minutes=offset)
        )

        if update_timestamp <= customer["updated_at"]:

            raise ValueError(
                "Update timestamp must be newer "
                "than the existing record."
            )

        updated_customer["customer_segment"] = (
            new_segment
        )

        updated_customer["updated_at"] = (
            update_timestamp.isoformat()
        )

        updated_customers.append(
            updated_customer
        )

        print(
            f"[UPDATE] {customer['customer_id']}: "
            f"{old_segment} -> {new_segment}"
        )

    return updated_customers


def write_incremental_batch(
    rows: list[dict],
) -> tuple:

    batch_directory = INCREMENTAL_DIR / BATCH_ID

    batch_directory.mkdir(
        parents=True,
        exist_ok=True,
    )

    file_path = batch_directory / "customers.csv"

    fieldnames = [
        field.name
        for field in get_schema("customers")
    ]

    buffer = io.StringIO(newline="")

    writer = csv.DictWriter(
        buffer,
        fieldnames=fieldnames,
    )

    writer.writeheader()

    writer.writerows(rows)

    payload = buffer.getvalue().encode("utf-8")

    if file_path.exists():

        if file_path.read_bytes() != payload:

            raise ValueError(
                "Batch already exists with different "
                "contents. Do not overwrite an "
                "existing incremental batch."
            )

        print("Existing identical batch preserved.")

    else:

        file_path.write_bytes(payload)

    checksum = hashlib.sha256(payload).hexdigest()

    return file_path, checksum


def main() -> None:

    print("CommerceFlow Incremental Data Generation")

    print("-" * 50)

    existing_customers = read_dataset("customers")

    existing_ids = {
        customer["customer_id"]
        for customer in existing_customers
    }

    if len(existing_ids) != len(existing_customers):

        raise ValueError(
            "Duplicate customer IDs in baseline."
        )

    if len(existing_customers) < UPDATED_CUSTOMER_COUNT:

        raise ValueError(
            "Insufficient baseline customers."
        )

    new_customers = generate_new_customers(
        existing_customers
    )

    updated_customers = generate_customer_updates(
        existing_customers
    )

    incremental_rows = (
        new_customers + updated_customers
    )

    incremental_ids = {
        customer["customer_id"]
        for customer in incremental_rows
    }

    if len(incremental_ids) != len(incremental_rows):

        raise ValueError(
            "Duplicate customer IDs in incremental batch."
        )

    file_path, checksum = write_incremental_batch(
        incremental_rows
    )

    validated_rows = read_dataset(
        "customers",
        data_dir=file_path.parent,
    )

    if len(validated_rows) != len(incremental_rows):

        raise ValueError(
            "Incremental validation count mismatch."
        )

    print("-" * 50)

    print(f"Batch ID: {BATCH_ID}")

    print(
        f"Baseline customers: "
        f"{len(existing_customers):,}"
    )

    print(
        f"New customers: "
        f"{len(new_customers):,}"
    )

    print(
        f"Updated customers: "
        f"{len(updated_customers):,}"
    )

    print(
        f"Incremental records: "
        f"{len(validated_rows):,}"
    )

    print(
        f"Expected historical records: "
        f"{len(existing_customers) + len(validated_rows):,}"
    )

    print(
        f"Expected unique customers: "
        f"{len(existing_customers) + len(new_customers):,}"
    )

    print(f"Output file: {file_path}")

    print(f"SHA-256: {checksum}")

    print("-" * 50)

    print(
        "Incremental data generation "
        "completed successfully."
    )


if __name__ == "__main__":
    main()