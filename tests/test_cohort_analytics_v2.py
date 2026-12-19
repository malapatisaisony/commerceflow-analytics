import unittest
from datetime import date

from src.cohort_analytics_v2 import compute_cohorts, reconcile, render_dashboard
from src.benchmark_incremental_v2 import run_benchmark


def order(customer, day, purchase=True):
    return dict(customer_id=customer, order_date=date.fromisoformat(day), is_purchase=purchase)


class CohortTests(unittest.TestCase):
    def setUp(self):
        self.orders = [
            order("A", "2025-01-01"), order("A", "2025-01-10"), order("B", "2025-01-11"),
            order("A", "2025-02-04"), order("C", "2025-02-10"),
            order("B", "2025-04-05"), order("C", "2025-04-10"),
            order("D", "2025-05-02"), order("E", "2025-01-04", False),
        ]
        self.activity, self.cohorts, self.monthly = compute_cohorts(self.orders)

    def test_complete_month_cutoff_and_distinctness(self):
        self.assertEqual(len(self.activity), 6)
        self.assertEqual({r["customer_id"] for r in self.activity}, {"A", "B", "C"})
        self.assertEqual({r["observation_end"] for r in self.activity}, {date(2025, 5, 1)})

    def test_cohort_zero_fill_and_reactivation(self):
        january = [r for r in self.cohorts if r["cohort_month"].month == 1]
        self.assertEqual([r["month_offset"] for r in january], [0, 1, 2, 3])
        self.assertEqual([r["active_customers"] for r in january], [2, 1, 0, 1])
        self.assertEqual([r["retention_rate"] for r in january], [1, 0.5, 0, 0.5])

    def test_monthly_retention_denominator_and_zero_month(self):
        self.assertEqual([r["active_customers"] for r in self.monthly], [2, 2, 0, 2])
        self.assertEqual([r["new_customers"] for r in self.monthly], [2, 1, 0, 0])
        self.assertEqual([r["returning_customers"] for r in self.monthly], [0, 1, 0, 2])
        self.assertEqual([r["monthly_retention_rate"] for r in self.monthly], [None, 0.5, 0, None])

    def test_horizon_is_capped_at_twelve_months(self):
        _, cohorts, _ = compute_cohorts([order("A", "2023-01-05"), order("B", "2025-02-01", False)])
        self.assertEqual(len(cohorts), 13)
        self.assertEqual(cohorts[-1]["month_offset"], 12)

    def test_empty_or_no_eligible_activity(self):
        with self.assertRaises(ValueError):
            compute_cohorts([])
        self.assertEqual(compute_cohorts([order("A", "2025-05-01")]), ([], [], []))

    def test_reconciliation_rejects_bad_values_and_duplicates(self):
        keys = ("cohort_month", "month_offset")
        reconcile(self.cohorts, list(reversed(self.cohorts)), keys)
        with self.assertRaises(ValueError):
            reconcile(self.cohorts, self.cohorts[1:], keys)
        with self.assertRaises(ValueError):
            reconcile(self.cohorts, self.cohorts + [self.cohorts[0]], keys)
        bad = [dict(self.cohorts[0], retention_rate=0.1)] + self.cohorts[1:]
        with self.assertRaises(ValueError):
            reconcile(self.cohorts, bad, keys)

    def test_dashboard_distinguishes_zero_and_unobserved(self):
        html = render_dashboard(self.cohorts, self.monthly)
        self.assertIn("0%", html)
        self.assertIn('aria-label="Not observed"', html)
        self.assertIn("May 2025", html)

    def test_small_benchmark(self):
        result = run_benchmark(100, 10, 5, 25)
        self.assertEqual(result["history_versions"], 115)
        self.assertEqual(result["distinct_customers"], 105)
        self.assertEqual(result["replay_append_calls"], 0)


if __name__ == "__main__":
    unittest.main()
