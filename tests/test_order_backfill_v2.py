import unittest
from datetime import date, datetime, timezone, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

from src.order_backfill_v2 import Window, Ledger, canonical, process_window

T = date(2026,1,1)


def window(start, end):
    return Window(T+timedelta(days=start), T+timedelta(days=end))


def order(i, day):
    d = T+timedelta(days=day)
    return dict(order_id=f"O{i}", customer_id="C1", order_timestamp=datetime.combine(d,datetime.min.time(),timezone.utc),
                order_date=d, order_status="paid", order_total="10.00", gross_collected_amount="10",
                refunded_amount="0", net_collected_amount="10")


class Warehouse:
    target_id = "test|created"
    def __init__(self):
        self.source = [order(i,i) for i in range(9)]
        self.saved = {}
        self.jobs = []
        self.fail = None

    def source_rows(self,w):
        return [row for row in self.source if w.start <= row["order_date"] < w.end]

    def window_rows(self,w):
        return self.saved.get(w.key, [])

    def totals(self):
        rows = [x for batch in self.saved.values() for x in batch]
        return len(rows), len({x["order_id"] for x in rows})

    def append(self,w,rows,job):
        self.jobs.append(job)
        if self.fail == "before":
            raise RuntimeError("interrupted before append")
        self.saved[w.key] = rows
        if self.fail == "after":
            raise RuntimeError("interrupted after append")


class TestBackfill(unittest.TestCase):
    def setUp(self):
        self.tmp=TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path=Path(self.tmp.name)/"ledger.sqlite3"
        self.warehouse=Warehouse()
        self.ledger=Ledger(self.path,self.warehouse)

    def test_out_of_order_windows_replay(self):
        ranges=[window(6,9),window(0,3),window(3,6)]
        first=[process_window(self.warehouse,self.ledger,w) for w in ranges]
        self.assertEqual([x[0] for x in first],["LOADED"]*3)
        self.assertEqual(self.warehouse.totals(),(9,9))
        replay=[process_window(self.warehouse,self.ledger,w) for w in ranges]
        self.assertEqual([x[0] for x in replay],["REPLAY"]*3)
        self.assertEqual([x[1:] for x in first],[x[1:] for x in replay])
        self.assertEqual(len(self.warehouse.jobs),3)

    def test_overlap_rejected(self):
        process_window(self.warehouse,self.ledger,window(0,3))
        with self.assertRaisesRegex(ValueError,"Overlapping"):
            process_window(self.warehouse,self.ledger,window(2,4))
        self.assertEqual(len(self.warehouse.jobs),1)

    def test_source_drift_rejected(self):
        w=window(0,3)
        process_window(self.warehouse,self.ledger,w)
        self.warehouse.source[0]["order_total"]="20.00"
        with self.assertRaisesRegex(RuntimeError,"source window changed"):
            process_window(self.warehouse,self.ledger,w)

    def test_recover_after_append(self):
        w=window(0,3)
        self.warehouse.fail="after"
        with self.assertRaises(RuntimeError):
            process_window(self.warehouse,self.ledger,w)
        self.assertEqual(self.ledger.total_committed(),0)
        self.warehouse.fail=None
        reopened=Ledger(self.path,self.warehouse)
        with self.assertRaisesRegex(RuntimeError,"pending"):
            process_window(self.warehouse,reopened,window(3,6))
        process_window(self.warehouse,reopened,w)
        self.assertEqual(len(self.warehouse.jobs),1)
        self.assertEqual(reopened.total_committed(),3)

    def test_recover_before_append(self):
        w=window(0,3)
        self.warehouse.fail="before"
        with self.assertRaises(RuntimeError):
            process_window(self.warehouse,self.ledger,w)
        self.warehouse.fail=None
        process_window(self.warehouse,Ledger(self.path,self.warehouse),w)
        self.assertEqual(self.warehouse.jobs[0],self.warehouse.jobs[1])
        self.assertEqual(self.warehouse.totals(),(3,3))

    def test_empty_window_replay(self):
        w=window(15,16)
        self.assertEqual(process_window(self.warehouse,self.ledger,w),("NOOP",0,None))
        self.assertEqual(process_window(self.warehouse,self.ledger,w),("REPLAY",0,None))
        self.assertFalse(self.warehouse.jobs)

    def test_duplicate_and_outside_window_checks(self):
        with self.assertRaisesRegex(ValueError,"Duplicate"):
            canonical([order(0,0),order(0,1)],window(0,3))
        with self.assertRaisesRegex(ValueError,"outside"):
            canonical([order(0,3)],window(0,3))
        with self.assertRaises(ValueError):
            window(0,32)

    def test_incarnation_guard(self):
        self.warehouse.target_id="test|new"
        with self.assertRaisesRegex(RuntimeError,"incarnation"):
            Ledger(self.path,self.warehouse)

    def test_missing_ledger_nonempty_fails(self):
        process_window(self.warehouse,self.ledger,window(0,3))
        with self.assertRaisesRegex(RuntimeError,"Nonempty"):
            Ledger(self.path.with_name("missing.sqlite3"),self.warehouse)


if __name__=="__main__":
    unittest.main()
