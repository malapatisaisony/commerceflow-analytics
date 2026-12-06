from google.cloud import bigquery

from src.schemas import SCHEMAS, Field


PROJECT_ID = "commerceflow-analytics"
DATASET_ID = "commerceflow_raw"
LOCATION = "US"


TYPE_MAPPING = {
    "STRING": "STRING",
    "INT64": "INTEGER",
    "NUMERIC": "NUMERIC",
    "BOOL": "BOOLEAN",
    "DATE": "DATE",
    "TIMESTAMP": "TIMESTAMP",
}


def build_bigquery_schema(
    fields: list[Field],
) -> list[bigquery.SchemaField]:

    return [
        bigquery.SchemaField(
            name=field.name,
            field_type=TYPE_MAPPING[field.data_type],
            mode="NULLABLE" if field.nullable else "REQUIRED",
        )
        for field in fields
    ]


def create_tables() -> None:

    client = bigquery.Client(
        project=PROJECT_ID,
        location=LOCATION,
    )

    print("CommerceFlow BigQuery Table Setup")
    print("-" * 60)

    total_tables = 0
    total_columns = 0

    for table_name, fields in SCHEMAS.items():

        table_id = (
            f"{PROJECT_ID}.{DATASET_ID}.{table_name}"
        )

        schema = build_bigquery_schema(fields)

        table = bigquery.Table(
            table_id,
            schema=schema,
        )

        table = client.create_table(
            table,
            exists_ok=True,
        )

        expected_schema = [
            (field.name, field.field_type, field.mode)
            for field in schema
        ]

        actual_schema = [
            (field.name, field.field_type, field.mode)
            for field in table.schema
        ]

        if actual_schema != expected_schema:
            raise ValueError(
                f"Schema mismatch for table: {table_id}"
            )

        print(
            f"Ready: {table.table_id} | "
            f"{len(table.schema)} columns"
        )

        total_tables += 1
        total_columns += len(table.schema)

    print("-" * 60)
    print(f"Total tables: {total_tables}")
    print(f"Total columns: {total_columns}")
    print("BigQuery table setup completed successfully.")


if __name__ == "__main__":
    create_tables()