
from pathlib import Path
import csv
import random
from datetime import datetime, timedelta
from decimal import Decimal, ROUND_HALF_UP

from faker import Faker


fake = Faker()
Faker.seed(42)
random.seed(42)

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data"

PRODUCT_CATEGORIES = {
    "Electronics": [
        "Wireless Headphones",
        "Bluetooth Speaker",
        "Smart Watch",
        "USB-C Hub",
        "Webcam",
    ],
    "Home": [
        "Desk Lamp",
        "Coffee Maker",
        "Storage Basket",
        "Throw Pillow",
        "Water Bottle",
    ],
    "Clothing": [
        "T-Shirt",
        "Hoodie",
        "Jeans",
        "Jacket",
        "Sweater",
    ],
    "Accessories": [
        "Backpack",
        "Wallet",
        "Sunglasses",
        "Cap",
        "Phone Case",
    ],
}

CUSTOMER_SEGMENTS = [
    "new",
    "regular",
    "loyal",
]

ORDER_STATUSES = [
    "pending",
    "paid",
    "shipped",
    "delivered",
    "cancelled",
    "refunded",
]


def money(value) -> Decimal:
    return Decimal(str(value)).quantize(
        Decimal("0.01"),
        rounding=ROUND_HALF_UP,
    )


def random_datetime(
    start_date: datetime,
    end_date: datetime,
) -> datetime:

    difference = end_date - start_date

    random_seconds = random.randint(
        0,
        int(difference.total_seconds()),
    )

    return start_date + timedelta(seconds=random_seconds)


def generate_customers(count: int = 1000) -> list[dict]:

    customers = []

    start_date = datetime(2024, 1, 1)
    end_date = datetime(2026, 11, 24)

    for customer_number in range(1, count + 1):

        signup_datetime = random_datetime(
            start_date,
            end_date,
        )

        first_name = fake.first_name()
        last_name = fake.last_name()

        customer = {
            "customer_id": f"CUST-{customer_number:06d}",
            "first_name": first_name,
            "last_name": last_name,
            "email": fake.unique.email(),
            "signup_date": signup_datetime.date().isoformat(),
            "country": "United States",
            "state": fake.state_abbr(),
            "customer_segment": random.choice(
                CUSTOMER_SEGMENTS
            ),
            "updated_at": signup_datetime.isoformat(),
        }

        customers.append(customer)

    return customers


def generate_products() -> list[dict]:

    products = []
    product_number = 1

    for category, product_names in PRODUCT_CATEGORIES.items():

        for product_name in product_names:

            created_at = random_datetime(
                datetime(2023, 1, 1),
                datetime(2025, 12, 31),
            )

            product = {
                "product_id": f"PROD-{product_number:04d}",
                "product_name": product_name,
                "category": category,
                "brand": fake.company(),
                "unit_price": money(
                    random.uniform(10.00, 500.00)
                ),
                "is_active": random.choice(
                    [True, True, True, False]
                ),
                "created_at": created_at.isoformat(),
                "updated_at": created_at.isoformat(),
            }

            products.append(product)
            product_number += 1

    return products


def generate_orders_and_items(
    customers: list[dict],
    products: list[dict],
    count: int = 3000,
) -> tuple[list[dict], list[dict]]:

    orders = []
    order_items = []

    order_item_number = 1
    end_date = datetime(2026, 11, 24)

    active_products = [
        product
        for product in products
        if product["is_active"]
    ]

    if not active_products:
        raise ValueError("No active products available.")

    earliest_product_date = min(
        datetime.fromisoformat(product["created_at"])
        for product in active_products
    )

    for order_number in range(1, count + 1):

        customer = random.choice(customers)

        signup_datetime = datetime.fromisoformat(
            customer["updated_at"]
        )

        earliest_order_date = max(
            signup_datetime,
            earliest_product_date,
        )

        order_timestamp = random_datetime(
            earliest_order_date,
            end_date,
        )

        order_id = f"ORD-{order_number:07d}"

        available_products = [
            product
            for product in active_products
            if datetime.fromisoformat(
                product["created_at"]
            ) <= order_timestamp
        ]

        number_of_items = random.randint(
            1,
            min(4, len(available_products)),
        )

        selected_products = random.sample(
            available_products,
            number_of_items,
        )

        subtotal = Decimal("0.00")

        for product in selected_products:

            quantity = random.randint(1, 3)

            unit_price = money(product["unit_price"])

            gross_amount = money(
                quantity * unit_price
            )

            discount_rate = random.choice([
                Decimal("0.00"),
                Decimal("0.00"),
                Decimal("0.05"),
                Decimal("0.10"),
                Decimal("0.15"),
            ])

            discount_amount = money(
                gross_amount * discount_rate
            )

            line_total = money(
                gross_amount - discount_amount
            )

            order_item = {
                "order_item_id": (
                    f"ITEM-{order_item_number:08d}"
                ),
                "order_id": order_id,
                "product_id": product["product_id"],
                "quantity": quantity,
                "unit_price": unit_price,
                "discount_amount": discount_amount,
                "line_total": line_total,
            }

            order_items.append(order_item)

            subtotal += line_total
            order_item_number += 1

        tax_amount = money(
            subtotal * Decimal("0.08")
        )

        shipping_amount = money(
            random.choice([0.00, 4.99, 7.99, 12.99])
        )

        order_total = money(
            subtotal + tax_amount + shipping_amount
        )

        order = {
            "order_id": order_id,
            "customer_id": customer["customer_id"],
            "order_timestamp": order_timestamp.isoformat(),
            "order_status": random.choice(ORDER_STATUSES),
            "shipping_country": customer["country"],
            "shipping_state": customer["state"],
            "subtotal": money(subtotal),
            "tax_amount": tax_amount,
            "shipping_amount": shipping_amount,
            "order_total": order_total,
            "updated_at": order_timestamp.isoformat(),
        }

        orders.append(order)

    return orders, order_items


def write_csv(
    filename: str,
    rows: list[dict],
) -> None:

    if not rows:
        return

    DATA_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    file_path = DATA_DIR / filename

    with file_path.open(
        "w",
        newline="",
        encoding="utf-8",
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=rows[0].keys(),
        )

        writer.writeheader()
        writer.writerows(rows)

    print(
        f"Wrote {len(rows)} rows to {file_path}"
    )


def main() -> None:

    customers = generate_customers()
    products = generate_products()

    orders, order_items = generate_orders_and_items(
        customers,
        products,
    )

    write_csv("customers.csv", customers)
    write_csv("products.csv", products)
    write_csv("orders.csv", orders)
    write_csv("order_items.csv", order_items)


if __name__ == "__main__":
    main()
