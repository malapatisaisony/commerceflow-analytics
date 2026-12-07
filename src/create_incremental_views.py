from collections import defaultdict

from google.cloud import bigquery

from src.create_bigquery_tables import (
    PROJECT_ID,
    LOCATION,
)

from src.create_incremental_warehouse import (
    DATASET_ID,
    TABLE_ID,
)

from src.load_incremental_bigquery import (
    index_history,
)


SCD2_VIEW_ID = (
    f"{DATASET_ID}.dim_customers_scd2"
)

CURRENT_VIEW_ID = (
    f"{DATASET_ID}.customers_current"
)

MAXIMUM_BYTES_BILLED = 1_000_000_000


SCD2_QUERY = f"""
WITH customer_versions AS (

    SELECT
        customer_id,
        first_name,
        last_name,
        email,
        signup_date,
        country,
        state,
        customer_segment,
        updated_at,
        batch_id,

        updated_at AS valid_from,

        LEAD(updated_at) OVER (
            PARTITION BY customer_id
            ORDER BY updated_at
        ) AS valid_to

    FROM `{TABLE_ID}`

)

SELECT
    *,
    valid_to IS NULL AS is_current

FROM customer_versions
""".strip()


CURRENT_QUERY = f"""
SELECT
    customer_id,
    first_name,
    last_name,
    email,
    signup_date,
    country,
    state,
    customer_segment,
    updated_at,
    batch_id

FROM `{SCD2_VIEW_ID}`

WHERE is_current = TRUE
""".strip()


def create_view(
    client,
    view_id,
    query,
    description,
):

    view = bigquery.Table(view_id)

    view.view_query = query

    view.view_use_legacy_sql = False

    view.description = description

    view = client.create_table(
        view,
        exists_ok=True,
    )

    if view.table_type != "VIEW":

        raise ValueError(
            f"Expected a logical view: {view_id}"
        )

    if (
        view.view_query.strip()
        != query.strip()
    ):

        raise ValueError(
            f"Existing view definition differs: "
            f"{view_id}"
        )

    if view.view_use_legacy_sql:

        raise ValueError(
            "Expected GoogleSQL view definition."
        )

    print("View ready:", view_id)

    return view


def query_rows(client, table_id):

    job_config = bigquery.QueryJobConfig(
        maximum_bytes_billed=MAXIMUM_BYTES_BILLED,
        use_legacy_sql=False,
    )

    job = client.query(
        f"SELECT * FROM `{table_id}`",
        job_config=job_config,
        location=LOCATION,
    )

    rows = [
        dict(row.items())
        for row in job.result()
    ]

    return rows


def build_expected_versions(history_rows):

    grouped = defaultdict(list)

    for row in history_rows:

        grouped[row["customer_id"]].append(row)

    expected_versions = []

    expected_current = []

    for customer_id, versions in grouped.items():

        versions = sorted(
            versions,
            key=lambda row: row["updated_at"],
        )

        for index, row in enumerate(versions):

            is_current = (
                index == len(versions) - 1
            )

            valid_to = (
                None
                if is_current
                else versions[index + 1]["updated_at"]
            )

            expected_versions.append(
                {
                    **row,
                    "valid_from": row["updated_at"],
                    "valid_to": valid_to,
                    "is_current": is_current,
                }
            )

            if is_current:

                expected_current.append(row)

    return (
        expected_versions,
        expected_current,
    )


def verify_views(client):

    history_table = client.get_table(TABLE_ID)

    history_rows = [
        dict(row.items())
        for row in client.list_rows(history_table)
    ]

    if len(history_rows) != history_table.num_rows:

        raise ValueError(
            "History table row count mismatch."
        )

    history_index = index_history(
        history_rows
    )

    (
        expected_versions,
        expected_current,
    ) = build_expected_versions(
        history_rows
    )

    actual_versions = query_rows(
        client,
        SCD2_VIEW_ID,
    )

    actual_current = query_rows(
        client,
        CURRENT_VIEW_ID,
    )

    if (
        index_history(actual_versions)
        != index_history(expected_versions)
    ):

        raise ValueError(
            "SCD Type 2 reconciliation failed."
        )

    if (
        index_history(actual_current)
        != index_history(expected_current)
    ):

        raise ValueError(
            "Current customer reconciliation failed."
        )

    current_ids = {
        row["customer_id"]
        for row in actual_current
    }

    if len(current_ids) != len(actual_current):

        raise ValueError(
            "Duplicate current customer records."
        )

    historical_versions = [
        row
        for row in actual_versions
        if not row["is_current"]
    ]

    current_versions = [
        row
        for row in actual_versions
        if row["is_current"]
    ]

    for row in actual_versions:

        if row["is_current"]:

            if row["valid_to"] is not None:

                raise ValueError(
                    "Current version has an end timestamp."
                )

        else:

            if (
                row["valid_to"] is None
                or row["valid_to"] <= row["valid_from"]
            ):

                raise ValueError(
                    "Invalid historical validity interval."
                )

    print("\nSCD TYPE 2 VERIFICATION")

    print("-" * 50)

    print(
        f"Source history records: "
        f"{len(history_index):,}"
    )

    print(
        f"SCD Type 2 records: "
        f"{len(actual_versions):,}"
    )

    print(
        f"Current versions: "
        f"{len(current_versions):,}"
    )

    print(
        f"Historical versions: "
        f"{len(historical_versions):,}"
    )

    print(
        f"Unique current customers: "
        f"{len(current_ids):,}"
    )

    print("Duplicate current customers: 0")

    print("Duplicate historical versions: 0")

    print("Validity interval verification: PASSED")

    print("SCD Type 2 reconciliation: PASSED")

    print("Current customer reconciliation: PASSED")

    print("\nCUSTOMER VERSION EXAMPLE")

    print("-" * 50)

    example = sorted(
        [
            row
            for row in actual_versions
            if row["customer_id"] == "CUST-000001"
        ],
        key=lambda row: row["valid_from"],
    )

    for row in example:

        print(
            f"Customer: {row['customer_id']}"
        )

        print(
            f"Segment: {row['customer_segment']}"
        )

        print(
            f"Valid from: {row['valid_from']}"
        )

        print(
            f"Valid to: {row['valid_to']}"
        )

        print(
            f"Is current: {row['is_current']}"
        )

        print(
            f"Batch ID: {row['batch_id']}"
        )

        print("-" * 30)


def main():

    print("CommerceFlow Incremental Views")

    print("=" * 50)

    client = bigquery.Client(
        project=PROJECT_ID,
        location=LOCATION,
    )

    create_view(
        client=client,
        view_id=SCD2_VIEW_ID,
        query=SCD2_QUERY,
        description=(
            "Customer version history with "
            "SCD Type 2 validity intervals."
        ),
    )

    create_view(
        client=client,
        view_id=CURRENT_VIEW_ID,
        query=CURRENT_QUERY,
        description=(
            "Latest customer version "
            "for each customer ID."
        ),
    )

    verify_views(client)

    print("\n" + "=" * 50)

    print(
        "All incremental view checks passed."
    )


if __name__ == "__main__":
    main()