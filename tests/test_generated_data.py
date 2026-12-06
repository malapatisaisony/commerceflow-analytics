
import csv
import unittest
from pathlib import Path
from decimal import Decimal, ROUND_HALF_UP
from collections import defaultdict


PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data"


def read_csv(filename):
    with (DATA_DIR / filename).open(
        "r", encoding="utf-8", newline=""
    ) as file:
        return list(csv.DictReader(file))


class TestGeneratedData(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.customers = read_csv("customers.csv")
        cls.products = read_csv("products.csv")
        cls.orders = read_csv("orders.csv")
        cls.order_items = read_csv("order_items.csv")

    def test_row_counts(self):
        self.assertEqual(len(self.customers), 1000)
        self.assertEqual(len(self.products), 20)
        self.assertEqual(len(self.orders), 3000)

        self.assertGreaterEqual(
            len(self.order_items), 3000
        )

        self.assertLessEqual(
            len(self.order_items), 12000
        )

    def test_unique_primary_keys(self):
        datasets = [
            (self.customers, "customer_id"),
            (self.products, "product_id"),
            (self.orders, "order_id"),
            (self.order_items, "order_item_id"),
        ]

        for rows, key in datasets:
            ids = [row[key] for row in rows]

            self.assertTrue(all(ids))
            self.assertEqual(
                len(ids),
                len(set(ids)),
                f"Duplicate IDs found in {key}",
            )

    def test_foreign_keys(self):
        customer_ids = {
            row["customer_id"]
            for row in self.customers
        }

        product_ids = {
            row["product_id"]
            for row in self.products
        }

        order_ids = {
            row["order_id"]
            for row in self.orders
        }

        for order in self.orders:
            self.assertIn(
                order["customer_id"],
                customer_ids,
            )

        for item in self.order_items:
            self.assertIn(
                item["order_id"],
                order_ids,
            )

            self.assertIn(
                item["product_id"],
                product_ids,
            )

    def test_line_totals(self):
        for item in self.order_items:

            quantity = int(item["quantity"])
            unit_price = Decimal(item["unit_price"])
            discount = Decimal(item["discount_amount"])
            line_total = Decimal(item["line_total"])

            gross = quantity * unit_price

            self.assertGreater(quantity, 0)
            self.assertGreater(unit_price, 0)
            self.assertGreaterEqual(discount, 0)
            self.assertLessEqual(discount, gross)

            expected_total = gross - discount

            self.assertEqual(
                line_total,
                expected_total,
                item["order_item_id"],
            )

    def test_order_totals(self):

        item_subtotals = defaultdict(Decimal)
        item_counts = defaultdict(int)

        for item in self.order_items:
            order_id = item["order_id"]

            item_subtotals[order_id] += Decimal(
                item["line_total"]
            )

            item_counts[order_id] += 1

        for order in self.orders:

            order_id = order["order_id"]

            subtotal = Decimal(order["subtotal"])
            tax = Decimal(order["tax_amount"])
            shipping = Decimal(order["shipping_amount"])
            total = Decimal(order["order_total"])

            self.assertGreaterEqual(
                item_counts[order_id], 1
            )

            self.assertLessEqual(
                item_counts[order_id], 4
            )

            self.assertEqual(
                subtotal,
                item_subtotals[order_id],
                order_id,
            )

            expected_tax = (
                subtotal * Decimal("0.08")
            ).quantize(
                Decimal("0.01"),
                rounding=ROUND_HALF_UP,
            )

            self.assertEqual(tax, expected_tax)

            self.assertEqual(
                total,
                subtotal + tax + shipping,
                order_id,
            )


if __name__ == "__main__":
    unittest.main()
