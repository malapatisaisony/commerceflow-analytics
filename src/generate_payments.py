
import csv
import random
from pathlib import Path
from datetime import datetime, timedelta
from decimal import Decimal


PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data"

PAYMENT_METHODS = [
    "credit_card",
    "debit_card",
    "paypal",
    "apple_pay",
    "google_pay",
]


def generate_payments(orders: list[dict]) -> list[dict]:

    rng = random.Random(42)

    payments = []
    payment_number = 1

    for order in orders:

        order_id = order["order_id"]
        order_status = order["order_status"]

        order_total = Decimal(order["order_total"])

        order_timestamp = datetime.fromisoformat(
            order["order_timestamp"]
        )

        payment_method = rng.choice(PAYMENT_METHODS)

        if order_status == "pending":
            payment_status = "pending"

        elif order_status == "cancelled":
            payment_status = "failed"

        elif order_status in [
            "paid",
            "shipped",
            "delivered",
            "refunded",
        ]:
            payment_status = "successful"

        else:
            raise ValueError(
                f"Unknown order status: {order_status}"
            )

        payment = {
            "payment_id": f"PAY-{payment_number:08d}",
            "order_id": order_id,
            "payment_timestamp": order_timestamp.isoformat(),
            "payment_method": payment_method,
            "payment_status": payment_status,
            "amount": order_total,
        }

        payments.append(payment)
        payment_number += 1

        if order_status == "refunded":

            refund_timestamp = (
                order_timestamp
                + timedelta(days=rng.randint(1, 7))
            )

            refund = {
                "payment_id": f"PAY-{payment_number:08d}",
                "order_id": order_id,
                "payment_timestamp": refund_timestamp.isoformat(),
                "payment_method": payment_method,
                "payment_status": "refunded",
                "amount": -order_total,
            }

            payments.append(refund)
            payment_number += 1

    return payments


def main() -> None:

    orders_path = DATA_DIR / "orders.csv"

    if not orders_path.exists():
        raise FileNotFoundError(
            "orders.csv not found. Run generate_data.py first."
        )

    with orders_path.open(
        "r",
        encoding="utf-8",
        newline="",
    ) as file:

        orders = list(csv.DictReader(file))

    payments = generate_payments(orders)

    payments_path = DATA_DIR / "payments.csv"

    fieldnames = [
        "payment_id",
        "order_id",
        "payment_timestamp",
        "payment_method",
        "payment_status",
        "amount",
    ]

    with payments_path.open(
        "w",
        encoding="utf-8",
        newline="",
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=fieldnames,
        )

        writer.writeheader()
        writer.writerows(payments)

    print(
        f"Wrote {len(payments)} rows to {payments_path}"
    )


if __name__ == "__main__":
    main()
