import io
import json
import unittest
from datetime import date, datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.error import HTTPError
from src.catalog_api_v2 import (
    fixture, local_api, fetch_inventory, request_json, validate_items, load_snapshot,
)

DAY=date(2026,12,19)
NOW=datetime(2026,12,19,16,0,tzinfo=timezone.utc)


class Warehouse:
    target_id="test.inventory"
    def __init__(self):
        self.data={}
        self.jobs=[]
        self.fail=False
    def dates(self):
        return list(self.data)
    def rows(self,day):
        return self.data.get(day.isoformat(),[])
    def append(self,day,rows,job):
        self.jobs.append(job)
        self.data[day.isoformat()]=rows
        if self.fail:
            raise RuntimeError("crashed after append")


class TestInventory(unittest.TestCase):
    def setUp(self):
        self.tmp=TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name)
        self.wh=Warehouse()

    def test_actual_local_http_pagination(self):
        with local_api(DAY) as base:
            rows,pages=fetch_inventory(base,DAY)
        self.assertEqual((rows,pages),(fixture(DAY),3))

    def test_cursor_cycle(self):
        response={"snapshot_date":DAY.isoformat(),"items":[],"next_cursor":"0"}
        with self.assertRaisesRegex(ValueError,"cursor repeated"):
            fetch_inventory("http://example.invalid/inventory",DAY,get=lambda _:response)

    def test_duplicate_and_malformed_items(self):
        with self.assertRaisesRegex(ValueError,"duplicate"):
            validate_items([fixture(DAY)[0]]*2)
        with self.assertRaisesRegex(ValueError,"quantity"):
            validate_items([dict(fixture(DAY)[0],available_quantity=True)])

    def test_retry_transient_429(self):
        calls=[]
        def opener(url,timeout):
            calls.append(url)
            if len(calls)<3:
                raise HTTPError(url,429,"rate limit",{},None)
            return io.BytesIO(json.dumps({"ok":True}).encode())
        self.assertEqual(request_json("http://example.invalid",opener=opener,sleeper=lambda _:None),{"ok":True})
        self.assertEqual(len(calls),3)

    def test_nontransient_not_retried(self):
        calls=[]
        def opener(url,timeout):
            calls.append(url)
            raise HTTPError(url,400,"bad request",{},None)
        with self.assertRaises(HTTPError):
            request_json("http://example.invalid",opener=opener,sleeper=lambda _:None)
        self.assertEqual(len(calls),1)

    def test_load_and_replay(self):
        first=load_snapshot(self.root,self.wh,DAY,fixture(DAY),NOW)
        replay=load_snapshot(self.root,self.wh,DAY,fixture(DAY),NOW)
        self.assertEqual((first[0],replay[0]),("LOADED","REPLAY"))
        self.assertEqual(first[1:],replay[1:])
        self.assertEqual(len(self.wh.jobs),1)

    def test_recovery_after_append(self):
        self.wh.fail=True
        with self.assertRaises(RuntimeError):
            load_snapshot(self.root,self.wh,DAY,fixture(DAY),NOW)
        self.wh.fail=False
        load_snapshot(self.root,self.wh,DAY,fixture(DAY),NOW)
        self.assertEqual(len(self.wh.jobs),1)

    def test_changed_snapshot_rejected(self):
        load_snapshot(self.root,self.wh,DAY,fixture(DAY),NOW)
        items=fixture(DAY)
        items[0]["available_quantity"]+=1
        with self.assertRaisesRegex(RuntimeError,"changed"):
            load_snapshot(self.root,self.wh,DAY,items,NOW)

    def test_missing_metadata_rejected(self):
        load_snapshot(self.root,self.wh,DAY,fixture(DAY),NOW)
        with self.assertRaisesRegex(RuntimeError,"Unregistered"):
            load_snapshot(self.root/"missing",self.wh,DAY,fixture(DAY),NOW)

if __name__=="__main__":
    unittest.main()
