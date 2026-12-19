"""Paginated local inventory API and guarded replay-safe BigQuery snapshot ingestion."""
import argparse
import hashlib
import json
import re
import time
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlencode, urlparse
from urllib.request import urlopen

from src.incremental_bigquery_v2 import DATASET, MAX_BYTES_BILLED
from src.validate_live_v2 import MARKER, PROJECT, check_billing

ROOT = Path(__file__).resolve().parents[1] / "data" / "v2_inventory_api"
TABLE = f"{PROJECT}.{DATASET}.inventory_api_snapshots_v2"
FIELDS = ("product_id", "supplier_code", "available_quantity", "snapshot_date", "extracted_at")
TYPES = ("STRING", "STRING", "INTEGER", "DATE", "TIMESTAMP")
ITEM_FIELDS = {"product_id", "supplier_code", "available_quantity"}


def digest(obj):
    return hashlib.sha256(json.dumps(obj,sort_keys=True,separators=(",",":")).encode()).hexdigest()


def fixture(day):
    return [
        {"product_id": f"PROD-{i:04d}", "supplier_code": f"SUP-{(i-1)%5+1:02d}",
         "available_quantity": int(digest([day.isoformat(),i])[:8],16)%251}
        for i in range(1,21)
    ]


@contextmanager
def local_api(day):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass
        def do_GET(self):
            url = urlparse(self.path)
            try:
                params = parse_qs(url.query, strict_parsing=True)
                if url.path != "/inventory" or params.get("date") != [day.isoformat()]:
                    raise ValueError("Unexpected request")
                cursor = int(params.get("cursor",["0"])[0])
                limit = int(params.get("limit",["7"])[0])
                if not 1 <= limit <= 10 or not 0 <= cursor < 20:
                    raise ValueError("Invalid page")
                end = cursor+limit
                body = json.dumps({"snapshot_date":day.isoformat(),
                    "items":fixture(day)[cursor:end],"next_cursor":str(end) if end<20 else None}).encode()
            except ValueError:
                self.send_error(400)
                return
            self.send_response(200)
            self.send_header("Content-Type","application/json")
            self.send_header("Content-Length",str(len(body)))
            self.end_headers()
            self.wfile.write(body)
    server = ThreadingHTTPServer(("127.0.0.1",0),Handler)
    thread = Thread(target=server.serve_forever,daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}/inventory"
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


def validate_items(items):
    if not isinstance(items,list):
        raise ValueError("Expected a list of inventory items")
    ids = set()
    for item in items:
        if not isinstance(item,dict) or set(item)!=ITEM_FIELDS:
            raise ValueError("Unexpected API item schema")
        key = item["product_id"]
        if not isinstance(key,str) or not re.fullmatch(r"PROD-[0-9]{4}",key) or key in ids:
            raise ValueError("Invalid or duplicate product ID")
        ids.add(key)
        if not isinstance(item["supplier_code"],str) or not re.fullmatch(r"SUP-[0-9]{2}",item["supplier_code"]):
            raise ValueError("Invalid supplier")
        if type(item["available_quantity"]) is not int or not 0 <= item["available_quantity"] <= 1_000_000:
            raise ValueError("Invalid inventory quantity")
    return sorted(items,key=lambda r:r["product_id"])


def request_json(url, *, opener=urlopen, sleeper=time.sleep):
    for attempt in range(3):
        try:
            with opener(url,timeout=5) as response:
                raw = response.read(256_001)
            if len(raw)>256_000:
                raise ValueError("API page too large")
            return json.loads(raw)
        except HTTPError as exc:
            if exc.code!=429 and not 500<=exc.code<600:
                raise
            if attempt==2:
                raise
        except (URLError,TimeoutError):
            if attempt==2:
                raise
        sleeper(0.25*(2**attempt))
    raise RuntimeError("Unreachable retry state")


def fetch_inventory(base, day, *, get=request_json):
    cursor = "0"
    seen = set()
    rows = []
    for page in range(1,11):
        if cursor in seen:
            raise ValueError("Pagination cursor repeated")
        seen.add(cursor)
        url = base+"?"+urlencode({"date":day.isoformat(),"cursor":cursor,"limit":7})
        data = get(url)
        if not isinstance(data,dict) or set(data)!={"snapshot_date","items","next_cursor"} or data["snapshot_date"]!=day.isoformat():
            raise ValueError("Unexpected API response schema or date")
        rows.extend(validate_items(data["items"]))
        next_cursor = data["next_cursor"]
        if next_cursor is None:
            return validate_items(rows),page
        if not isinstance(next_cursor,str) or not next_cursor or len(next_cursor)>100:
            raise ValueError("Invalid next cursor")
        cursor=next_cursor
    raise ValueError("API pagination limit exceeded")


def normalized(rows):
    data=[]
    ids=set()
    for item in rows:
        if set(item)!=set(FIELDS):
            raise ValueError("Unexpected snapshot schema")
        r=dict(item)
        key=r["product_id"]
        if key in ids:
            raise ValueError("Duplicate warehouse product")
        ids.add(key)
        day=r["snapshot_date"]
        ts=r["extracted_at"]
        if not isinstance(day,str):
            day=day.isoformat()
        if isinstance(ts,str):
            ts=datetime.fromisoformat(ts)
        if ts.utcoffset() is None:
            raise ValueError("Extraction time must be timezone-aware")
        r["snapshot_date"]=day
        r["extracted_at"]=ts.astimezone(timezone.utc).isoformat(timespec="microseconds")
        validate_items([{k:r[k] for k in ITEM_FIELDS}])
        data.append(r)
    return sorted(data,key=lambda r:r["product_id"])


def persist(path, plan):
    tmp=path.with_suffix(".tmp")
    if tmp.exists() or tmp.is_symlink():
        raise RuntimeError("Unexpected temporary metadata file; preserve and inspect")
    with tmp.open("x",encoding="utf-8") as stream:
        json.dump(plan,stream,sort_keys=True)
    tmp.replace(path)


def load_snapshot(root, warehouse, day, items, now=None):
    root=Path(root)
    if root.is_symlink():
        raise RuntimeError("Unsafe snapshot ledger root")
    root.mkdir(parents=True,exist_ok=True)
    items=validate_items(items)
    if {r["product_id"] for r in items}!={f"PROD-{i:04d}" for i in range(1,21)}:
        raise ValueError("Expected 20 catalog product IDs")
    key=day.isoformat()
    path=root/(key+".json")
    if path.is_symlink():
        raise RuntimeError("Unsafe plan path")
    saved_dates=set()
    committed_dates=set()
    for file in root.glob("*.json"):
        if file.is_symlink():
            raise RuntimeError("Unsafe ledger file")
        old=json.loads(file.read_text(encoding="utf-8"))
        if old["target"]!=warehouse.target_id:
            raise RuntimeError("Inventory target incarnation changed")
        if old["status"]=="PENDING" and file!=path:
            raise RuntimeError("Recover pending inventory snapshot first")
        saved_dates.add(file.stem)
        if old["status"]=="SUCCESS":
            committed_dates.add(file.stem)
    actual_dates=set(warehouse.dates())
    if not committed_dates<=actual_dates<=saved_dates:
        raise RuntimeError("Unregistered or missing committed warehouse snapshot; preserve metadata")
    if path.exists():
        plan=json.loads(path.read_text(encoding="utf-8"))
        if (plan["target"]!=warehouse.target_id or plan["status"] not in {"PENDING","SUCCESS"}
                or plan["input_digest"]!=digest(items)
                or digest(plan["rows"])!=plan["payload_digest"]
                or [{k:r[k] for k in ITEM_FIELDS} for r in plan["rows"]]!=items):
            raise RuntimeError("Snapshot contents or persisted metadata changed")
    else:
        ts=(now or datetime.now(timezone.utc)).astimezone(timezone.utc)
        if ts.date()!=day:
            raise ValueError("A new snapshot must use the current UTC extraction date")
        rows=normalized([dict(r,snapshot_date=key,extracted_at=ts) for r in items])
        plan={"target":warehouse.target_id,"status":"PENDING","rows":rows,"input_digest":digest(items),
              "payload_digest":digest(rows),"job_id":"cf_inventory_"+digest([warehouse.target_id,key,digest(rows)])}
        persist(path,plan)
    if plan["job_id"]!="cf_inventory_"+digest([warehouse.target_id,key,plan["payload_digest"]]):
        raise RuntimeError("Snapshot job identity changed")
    actual=normalized(warehouse.rows(day))
    replay=plan["status"]=="SUCCESS"
    if not actual and not replay:
        warehouse.append(day,plan["rows"],plan["job_id"])
        actual=normalized(warehouse.rows(day))
    if actual!=plan["rows"]:
        raise RuntimeError("Inventory reconciliation failed")
    if not replay:
        plan["status"]="SUCCESS"
        persist(path,plan)
    return "REPLAY" if replay else "LOADED",len(actual),plan["job_id"]


class BigQueryInventory:
    def __init__(self,client,bq,missing,conflict,root):
        self.client,self.bq,self.missing,self.conflict=client,bq,missing,conflict
        dataset=client.get_dataset(f"{PROJECT}.{DATASET}")
        if dataset.location!="US" or dataset.labels.get("commerceflow")!=MARKER["commerceflow"]:
            raise RuntimeError("Not the dedicated V2 dataset")
        for name in ("stg_inventory_api_v2","mart_product_inventory_v2"):
            try:
                relation=client.get_table(f"{PROJECT}.{DATASET}.{name}")
            except missing:
                continue
            if relation.table_type!="VIEW":
                raise RuntimeError("Refusing to overwrite non-view")
        try:
            table=client.get_table(TABLE)
        except missing:
            if any(root.glob("*.json")):
                raise RuntimeError("Inventory table missing with existing plans; do not recreate")
            table=bq.Table(TABLE,schema=[bq.SchemaField(n,t,mode="REQUIRED") for n,t in zip(FIELDS,TYPES)])
            table.labels={"commerceflow":"v2-inventory-api"}
            table.expires=datetime.now(timezone.utc)+timedelta(days=59)
            try:
                client.create_table(table)
            except conflict:
                pass
            table=client.get_table(TABLE)
        if (table.labels.get("commerceflow")!="v2-inventory-api" or table.table_type!="TABLE"
                or table.location!="US" or table.created is None
                or {f.name:(f.field_type,f.mode) for f in table.schema}!={n:(t,"REQUIRED") for n,t in zip(FIELDS,TYPES)}):
            raise RuntimeError("Unexpected inventory target")
        self.created=table.created
        self.target_id=f"{TABLE}|{table.created.isoformat()}"

    def guard(self):
        if self.client.get_table(TABLE).created!=self.created:
            raise RuntimeError("Inventory target recreated")

    def query(self,sql,params=()):
        self.guard()
        config=self.bq.QueryJobConfig(query_parameters=list(params),maximum_bytes_billed=MAX_BYTES_BILLED,use_legacy_sql=False)
        return [dict(r) for r in self.client.query(sql,job_config=config,project=PROJECT,location="US").result()]

    def dates(self):
        return [r["snapshot_date"].isoformat() for r in self.query(f"SELECT DISTINCT snapshot_date FROM `{TABLE}`")]

    def rows(self,day):
        return self.query(f"SELECT {', '.join(FIELDS)} FROM `{TABLE}` WHERE snapshot_date=@day",
                          [self.bq.ScalarQueryParameter("day","DATE",day)])

    def append(self,day,rows,job_id):
        self.guard()
        try:
            job=self.client.get_job(job_id,project=PROJECT,location="US")
        except self.missing:
            config=self.bq.LoadJobConfig(schema=[self.bq.SchemaField(n,t,mode="REQUIRED") for n,t in zip(FIELDS,TYPES)],
                write_disposition="WRITE_APPEND",create_disposition="CREATE_NEVER",max_bad_records=0,autodetect=False)
            try:
                job=self.client.load_table_from_json(rows,TABLE,job_id=job_id,job_config=config,project=PROJECT,location="US")
            except self.conflict:
                job=self.client.get_job(job_id,project=PROJECT,location="US")
        if (not isinstance(job,self.bq.LoadJob) or job.job_id!=job_id
                or job.destination!=self.bq.TableReference.from_string(TABLE) or job.write_disposition!="WRITE_APPEND"):
            raise RuntimeError("Inventory load job mismatch")
        job.result()
        if job.output_rows!=len(rows):
            raise RuntimeError("Inventory load count mismatch")
        self.guard()


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--live",action="store_true")
    if not parser.parse_args().live:
        parser.error("Explicit --live required")
    check_billing()
    day=datetime.now(timezone.utc).date()
    if ROOT.is_symlink():
        raise RuntimeError("Unsafe inventory root")
    with local_api(day) as base:
        items,pages=fetch_inventory(base,day)
        replay_items,replay_pages=fetch_inventory(base,day)
    print(f"HTTP API: {len(items)} items across {pages} pages; replay fetched {replay_pages} pages")
    from google.cloud import bigquery
    from google.api_core.exceptions import NotFound,Conflict
    client=bigquery.Client(project=PROJECT,location="US")
    try:
        warehouse=BigQueryInventory(client,bigquery,NotFound,Conflict,ROOT)
        first=load_snapshot(ROOT,warehouse,day,items)
        class ReplayOnly:
            target_id=warehouse.target_id
            rows=staticmethod(warehouse.rows)
            dates=staticmethod(warehouse.dates)
            @staticmethod
            def append(*args):
                raise RuntimeError("Replay attempted append")
        replay=load_snapshot(ROOT,ReplayOnly(),day,replay_items)
        if first[1:]!=replay[1:] or replay[0]!="REPLAY":
            raise RuntimeError("Replay changed inventory snapshot")
        print(f"PASS: {day}: {first[0]} {first[1]} products; exact replay with zero append calls")
        print("LIVE INVENTORY API INGESTION PASSED")
    finally:
        client.close()


if __name__=="__main__":
    main()
