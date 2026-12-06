
import csv
import random
from pathlib import Path
from datetime import datetime, timedelta


PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data"

DATA_END_DATE = datetime(2026, 11, 24)

EVENT_TYPES = [
    "page_view",
    "product_view",
    "add_to_cart",
    "checkout_started",
    "purchase",
]

DEVICE_TYPES = [
    "mobile",
    "desktop",
    "tablet",
]

TRAFFIC_SOURCES = [
    "organic_search",
    "direct",
    "paid_search",
    "social_media",
    "email",
    "referral",
]

PURCHASE_STATUSES = {
    "paid",
    "shipped",
    "delivered",
    "refunded",
}


def read_csv(filename):
    with (DATA_DIR / filename).open(
        "r",
        encoding="utf-8",
        newline="",
    ) as file:
        return list(csv.DictReader(file))


def generate_events(
    customers: list[dict],
    products: list[dict],
    orders: list[dict],
    order_items: list[dict],
    browsing_sessions: int = 2000,
) -> list[dict]:

    rng = random.Random(42)

    events = []

    customers_by_id = {
        customer["customer_id"]: customer
        for customer in customers
    }

    products_by_id = {
        product["product_id"]: product
        for product in products
    }

    items_by_order = {}

    for item in order_items:
        items_by_order.setdefault(
            item["order_id"], []
        ).append(item)

    active_products = [
        product
        for product in products
        if product["is_active"].lower() == "true"
    ]

    session_number = 0

    def create_session(
        customer,
        product,
        end_time,
        stages,
        order_id="",
    ):

        nonlocal session_number

        session_number += 1

        session_id = f"SESSION-{session_number:08d}"

        device = rng.choices(
            DEVICE_TYPES,
            weights=[60, 30, 10],
            k=1,
        )[0]

        traffic_source = rng.choice(
            TRAFFIC_SOURCES
        )

        signup_time = datetime.fromisoformat(
            customer["updated_at"]
        )

        product_created = datetime.fromisoformat(
            product["created_at"]
        )

        start_time = max(
            signup_time,
            product_created,
            end_time - timedelta(minutes=20),
        )

        duration = end_time - start_time

        for index, event_type in enumerate(
            EVENT_TYPES[:stages]
        ):

            if stages == 1:
                event_time = end_time
            else:
                event_time = (
                    start_time
                    + duration * index / (stages - 1)
                )

            event = {
                "event_id": (
                    f"EVT-{len(events) + 1:09d}"
                ),
                "customer_id": customer["customer_id"],
                "session_id": session_id,
                "event_timestamp": event_time.isoformat(),
                "event_type": event_type,
                "product_id": (
                    product["product_id"]
                    if event_type in [
                        "product_view",
                        "add_to_cart",
                    ]
                    else ""
                ),
                "device_type": device,
                "traffic_source": traffic_source,
                "order_id": (
                    order_id
                    if event_type == "purchase"
                    else ""
                ),
            }

            events.append(event)

    # Generate sessions associated with existing orders.

    for order in orders:

        customer = customers_by_id[
            order["customer_id"]
        ]

        first_item = items_by_order[
            order["order_id"]
        ][0]

        product = products_by_id[
            first_item["product_id"]
        ]

        order_time = datetime.fromisoformat(
            order["order_timestamp"]
        )

        if order["order_status"] in PURCHASE_STATUSES:
            stages = 5
        else:
            stages = 4

        create_session(
            customer=customer,
            product=product,
            end_time=order_time,
            stages=stages,
            order_id=order["order_id"],
        )

    # Generate additional sessions without purchases.

    for _ in range(browsing_sessions):

        customer = rng.choice(customers)
        product = rng.choice(active_products)

        earliest_time = max(
            datetime.fromisoformat(
                customer["updated_at"]
            ),
            datetime.fromisoformat(
                product["created_at"]
            ),
        )

        available_seconds = int(
            (
                DATA_END_DATE - earliest_time
            ).total_seconds()
        )

        end_time = earliest_time + timedelta(
            seconds=rng.randint(
                0,
                available_seconds,
            )
        )

        stages = rng.choices(
            [1, 2, 3, 4],
            weights=[35, 35, 20, 10],
            k=1,
        )[0]

        create_session(
            customer=customer,
            product=product,
            end_time=end_time,
            stages=stages,
        )

    return events


def main() -> None:

    customers = read_csv("customers.csv")
    products = read_csv("products.csv")
    orders = read_csv("orders.csv")
    order_items = read_csv("order_items.csv")

    events = generate_events(
        customers,
        products,
        orders,
        order_items,
    )

    events_path = DATA_DIR / "events.csv"

    with events_path.open(
        "w",
        encoding="utf-8",
        newline="",
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=[
                "event_id",
                "customer_id",
                "session_id",
                "event_timestamp",
                "event_type",
                "product_id",
                "device_type",
                "traffic_source",
                "order_id",
            ],
        )

        writer.writeheader()
        writer.writerows(events)

    print(
        f"Wrote {len(events)} rows to {events_path}"
    )


if __name__ == "__main__":
    main()
