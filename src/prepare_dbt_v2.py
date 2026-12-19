"""Read-only guard before the dedicated V2 dbt build."""
from src.incremental_bigquery_v2 import BigQueryHistory, DATASET
from src.validate_live_v2 import PROJECT, MARKER, check_billing

MODELS = (
    "dim_customers_scd2_v2",
    "dim_customers_current_v2",
    "demo_orders_v2",
    "fact_orders_customer_asof_v2",
)


def validate_target(client, not_found):
    dataset = client.get_dataset(f"{PROJECT}.{DATASET}")
    if dataset.location != "US" or dataset.labels.get("commerceflow") != MARKER["commerceflow"]:
        raise RuntimeError("Not the dedicated V2 validation dataset")
    warehouse = BigQueryHistory(client, PROJECT)
    table = client.get_table(warehouse.table_id)
    if table.labels.get("commerceflow") != MARKER["commerceflow"]:
        raise RuntimeError("Not the dedicated V2 history table")
    for name in MODELS:
        try:
            relation = client.get_table(f"{PROJECT}.{DATASET}.{name}")
        except not_found:
            continue
        if relation.table_type != "VIEW":
            raise RuntimeError(f"Refusing to overwrite a non-view relation: {name}")


def main():
    check_billing()
    from google.cloud import bigquery
    from google.api_core.exceptions import NotFound
    client = bigquery.Client(project=PROJECT, location="US")
    try:
        validate_target(client, NotFound)
    finally:
        client.close()
    print("PASS: V2 dbt target and history schema confirmed")


if __name__ == "__main__":
    main()
