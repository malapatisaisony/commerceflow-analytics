
import csv
import unittest
from pathlib import Path
from datetime import datetime
from collections import defaultdict, Counter


PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data"

EVENT_TYPES = [
    "page_view",
    "product_view",
    "add_to_cart",
    "checkout_started",
    "purchase",
]

PURCHASE_STATUSES = {
    "paid",
    "shipped",
    "delivered",
    "refunded",
}


def read_csv(filename):
    with (DATA_DIR / filename).open(
        "r", encoding="utf-8", newline=""
    ) as file:
        return list(csv.DictReader(file))


class TestEvents(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.events = read_csv("events.csv")

        cls.customers = {
            row["customer_id"]: row
            for row in read_csv("customers.csv")
        }

        cls.products = {
            row["product_id"]: row
            for row in read_csv("products.csv")
        }

        cls.orders = {
            row["order_id"]: row
            for row in read_csv("orders.csv")
        }

        cls.items_by_order = defaultdict(set)

        for item in read_csv("order_items.csv"):
            cls.items_by_order[
                item["order_id"]
            ].add(item["product_id"])

        cls.sessions = defaultdict(list)

        for event in cls.events:
            cls.sessions[
                event["session_id"]
            ].append(event)

    def test_unique_event_ids(self):
        event_ids = [
            event["event_id"]
            for event in self.events
        ]

        self.assertTrue(all(event_ids))

        self.assertEqual(
            len(event_ids),
            len(set(event_ids)),
        )

    def test_event_foreign_keys(self):
        for event in self.events:

            self.assertIn(
                event["customer_id"],
                self.customers,
            )

            if event["product_id"]:
                self.assertIn(
                    event["product_id"],
                    self.products,
                )

            if event["order_id"]:
                self.assertIn(
                    event["order_id"],
                    self.orders,
                )

    def test_event_types(self):
        for event in self.events:

            self.assertIn(
                event["event_type"],
                EVENT_TYPES,
            )

            if event["event_type"] in [
                "product_view",
                "add_to_cart",
            ]:
                self.assertTrue(event["product_id"])
            else:
                self.assertFalse(event["product_id"])

            if event["event_type"] == "purchase":
                self.assertTrue(event["order_id"])
            else:
                self.assertFalse(event["order_id"])

    def test_session_count(self):
        self.assertEqual(
            len(self.sessions),
            5000,
        )

        self.assertNotIn("", self.sessions)

    def test_session_consistency(self):
        for session_id, events in self.sessions.items():

            for field in [
                "customer_id",
                "device_type",
                "traffic_source",
            ]:
                values = {
                    event[field]
                    for event in events
                }

                self.assertEqual(
                    len(values),
                    1,
                    f"{session_id}: {field}",
                )

    def test_event_sequence(self):
        for session_id, events in self.sessions.items():

            actual = [
                event["event_type"]
                for event in events
            ]

            expected = EVENT_TYPES[:len(events)]

            self.assertEqual(
                actual,
                expected,
                session_id,
            )

            timestamps = [
                datetime.fromisoformat(
                    event["event_timestamp"]
                )
                for event in events
            ]

            self.assertEqual(
                timestamps,
                sorted(timestamps),
                session_id,
            )

    def test_event_timestamps(self):
        for event in self.events:

            event_time = datetime.fromisoformat(
                event["event_timestamp"]
            )

            customer = self.customers[
                event["customer_id"]
            ]

            signup_time = datetime.fromisoformat(
                customer["updated_at"]
            )

            self.assertGreaterEqual(
                event_time,
                signup_time,
            )

            if event["product_id"]:

                product = self.products[
                    event["product_id"]
                ]

                created_at = datetime.fromisoformat(
                    product["created_at"]
                )

                self.assertGreaterEqual(
                    event_time,
                    created_at,
                )

    def test_purchase_order_consistency(self):

        purchase_counts = Counter()

        for event in self.events:

            if event["event_type"] != "purchase":
                continue

            order_id = event["order_id"]
            order = self.orders[order_id]

            purchase_counts[order_id] += 1

            self.assertEqual(
                event["customer_id"],
                order["customer_id"],
            )

            self.assertIn(
                order["order_status"],
                PURCHASE_STATUSES,
            )

            self.assertEqual(
                event["event_timestamp"],
                order["order_timestamp"],
            )

            session = self.sessions[
                event["session_id"]
            ]

            for session_event in session:
                if session_event["product_id"]:
                    self.assertIn(
                        session_event["product_id"],
                        self.items_by_order[order_id],
                    )

        for order_id, order in self.orders.items():

            expected_count = (
                1
                if order["order_status"]
                in PURCHASE_STATUSES
                else 0
            )

            self.assertEqual(
                purchase_counts[order_id],
                expected_count,
                order_id,
            )


if __name__ == "__main__":
    unittest.main()
