
import csv
import unittest
from pathlib import Path
from decimal import Decimal
from datetime import datetime
from collections import defaultdict


PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data"


def read_csv(filename):
    with (DATA_DIR / filename).open(
        "r", encoding="utf-8", newline=""
    ) as file:
        return list(csv.DictReader(file))


class TestPayments(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.orders = read_csv("orders.csv")
        cls.payments = read_csv("payments.csv")

        cls.orders_by_id = {
            order["order_id"]: order
            for order in cls.orders
        }

        cls.payments_by_order = defaultdict(list)

        for payment in cls.payments:
            cls.payments_by_order[
                payment["order_id"]
            ].append(payment)

    def test_unique_payment_ids(self):
        payment_ids = [
            payment["payment_id"]
            for payment in self.payments
        ]

        self.assertTrue(all(payment_ids))

        self.assertEqual(
            len(payment_ids),
            len(set(payment_ids)),
        )

    def test_payment_foreign_keys(self):
        for payment in self.payments:
            self.assertIn(
                payment["order_id"],
                self.orders_by_id,
            )

    def test_payment_statuses(self):
        expected_statuses = {
            "pending": ["pending"],
            "cancelled": ["failed"],
            "paid": ["successful"],
            "shipped": ["successful"],
            "delivered": ["successful"],
            "refunded": [
                "successful",
                "refunded",
            ],
        }

        for order in self.orders:
            order_id = order["order_id"]

            payments = self.payments_by_order[
                order_id
            ]

            actual = [
                payment["payment_status"]
                for payment in payments
            ]

            expected = expected_statuses[
                order["order_status"]
            ]

            self.assertCountEqual(
                actual,
                expected,
                order_id,
            )

    def test_payment_amounts(self):
        for payment in self.payments:

            order = self.orders_by_id[
                payment["order_id"]
            ]

            order_total = Decimal(
                order["order_total"]
            )

            payment_amount = Decimal(
                payment["amount"]
            )

            if payment["payment_status"] == "refunded":
                expected = -order_total
            else:
                expected = order_total

            self.assertEqual(
                payment_amount,
                expected,
                payment["payment_id"],
            )

    def test_refund_balance(self):
        for order in self.orders:

            if order["order_status"] != "refunded":
                continue

            payments = self.payments_by_order[
                order["order_id"]
            ]

            net_amount = sum(
                (
                    Decimal(payment["amount"])
                    for payment in payments
                    if payment["payment_status"]
                    in ["successful", "refunded"]
                ),
                Decimal("0.00"),
            )

            self.assertEqual(
                net_amount,
                Decimal("0.00"),
                order["order_id"],
            )

    def test_payment_timestamps(self):
        for payment in self.payments:

            order = self.orders_by_id[
                payment["order_id"]
            ]

            order_time = datetime.fromisoformat(
                order["order_timestamp"]
            )

            payment_time = datetime.fromisoformat(
                payment["payment_timestamp"]
            )

            self.assertGreaterEqual(
                payment_time,
                order_time,
            )

            if payment["payment_status"] == "refunded":
                self.assertGreater(
                    payment_time,
                    order_time,
                )


if __name__ == "__main__":
    unittest.main()
