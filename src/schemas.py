
from dataclasses import dataclass


@dataclass(frozen=True)
class Field:
    name: str
    data_type: str
    nullable: bool = False


SCHEMAS = {

    "customers": [
        Field("customer_id", "STRING"),
        Field("first_name", "STRING"),
        Field("last_name", "STRING"),
        Field("email", "STRING"),
        Field("signup_date", "DATE"),
        Field("country", "STRING"),
        Field("state", "STRING"),
        Field("customer_segment", "STRING"),
        Field("updated_at", "TIMESTAMP"),
    ],

    "products": [
        Field("product_id", "STRING"),
        Field("product_name", "STRING"),
        Field("category", "STRING"),
        Field("brand", "STRING"),
        Field("unit_price", "NUMERIC"),
        Field("is_active", "BOOL"),
        Field("created_at", "TIMESTAMP"),
        Field("updated_at", "TIMESTAMP"),
    ],

    "orders": [
        Field("order_id", "STRING"),
        Field("customer_id", "STRING"),
        Field("order_timestamp", "TIMESTAMP"),
        Field("order_status", "STRING"),
        Field("shipping_country", "STRING"),
        Field("shipping_state", "STRING"),
        Field("subtotal", "NUMERIC"),
        Field("tax_amount", "NUMERIC"),
        Field("shipping_amount", "NUMERIC"),
        Field("order_total", "NUMERIC"),
        Field("updated_at", "TIMESTAMP"),
    ],

    "order_items": [
        Field("order_item_id", "STRING"),
        Field("order_id", "STRING"),
        Field("product_id", "STRING"),
        Field("quantity", "INT64"),
        Field("unit_price", "NUMERIC"),
        Field("discount_amount", "NUMERIC"),
        Field("line_total", "NUMERIC"),
    ],

    "payments": [
        Field("payment_id", "STRING"),
        Field("order_id", "STRING"),
        Field("payment_timestamp", "TIMESTAMP"),
        Field("payment_method", "STRING"),
        Field("payment_status", "STRING"),
        Field("amount", "NUMERIC"),
    ],

    "events": [
        Field("event_id", "STRING"),
        Field("customer_id", "STRING"),
        Field("session_id", "STRING"),
        Field("event_timestamp", "TIMESTAMP"),
        Field("event_type", "STRING"),
        Field("product_id", "STRING", nullable=True),
        Field("device_type", "STRING"),
        Field("traffic_source", "STRING"),
        Field("order_id", "STRING", nullable=True),
    ],
}


PRIMARY_KEYS = {
    "customers": "customer_id",
    "products": "product_id",
    "orders": "order_id",
    "order_items": "order_item_id",
    "payments": "payment_id",
    "events": "event_id",
}


def get_schema(dataset_name: str) -> list[Field]:

    if dataset_name not in SCHEMAS:
        raise ValueError(
            f"Unknown dataset: {dataset_name}"
        )

    return SCHEMAS[dataset_name]


def main() -> None:

    print("CommerceFlow Source Schemas")
    print("-" * 40)

    for dataset_name, fields in SCHEMAS.items():

        print(
            f"{dataset_name}: "
            f"{len(fields)} columns | "
            f"Primary key: {PRIMARY_KEYS[dataset_name]}"
        )

    print("-" * 40)
    print(f"Total datasets: {len(SCHEMAS)}")


if __name__ == "__main__":
    main()
