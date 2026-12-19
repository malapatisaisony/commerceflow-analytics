"""BigQuery adapter for an isolated V2 append-only customer history table.

No cloud calls at import time. Provisioning and CLI wiring are separate steps.
"""
import re

DATASET = "commerceflow_incremental_v2"
TABLE = "customers_history"
ANALYTICS_TABLE = "customers_history_analytics"
MAX_BYTES_BILLED = 1_000_000_000
CUSTOMER_FIELDS = ("customer_id", "first_name", "last_name", "email", "signup_date",
                   "country", "state", "customer_segment", "updated_at")
FIELD_TYPES = ("STRING", "STRING", "STRING", "STRING", "DATE", "STRING", "STRING", "STRING", "TIMESTAMP")


class BigQueryHistory:
    """Uses only query and batch load jobs, not BigQuery DML.

    Requires a provisioned US table with the customer schema plus batch_id.
    Assumes a dedicated table and a single writer; no cross-machine locking.
    """

    def __init__(self, client, project: str, table_name: str = TABLE):
        from google.cloud import bigquery
        if not re.fullmatch(r"[a-z][a-z0-9-]{4,28}[a-z0-9]", project):
            raise ValueError("Expected a Google Cloud project ID")
        if table_name not in {TABLE, ANALYTICS_TABLE}:
            raise ValueError("Expected an allow-listed V2 history table")
        self.bq = bigquery
        self.client = client
        self.table_id = f"{project}.{DATASET}.{table_name}"
        self.project = project
        table = client.get_table(self.table_id)
        expected = dict(zip(CUSTOMER_FIELDS + ("batch_id",), FIELD_TYPES + ("STRING",)))
        actual = {f.name: f.field_type for f in table.schema}
        if actual != expected or any(f.mode != "REQUIRED" for f in table.schema):
            raise ValueError("Unexpected V2 warehouse schema")
        if table.table_type != "TABLE" or table.created is None or table.location != "US":
            raise ValueError("Expected an isolated US physical history table")
        self.created = table.created
        self.target_id = f"{self.table_id}|{table.created.isoformat()}"

    def _check_incarnation(self):
        if self.client.get_table(self.table_id).created != self.created:
            raise ValueError("Warehouse table incarnation changed; stop and recover")

    def _query(self, sql, params=()):
        self._check_incarnation()
        config = self.bq.QueryJobConfig(query_parameters=list(params), maximum_bytes_billed=MAX_BYTES_BILLED,
                                       use_legacy_sql=False)
        return list(self.client.query(sql, job_config=config, location="US", project=self.project).result())

    def is_empty(self):
        return not self._query(f"SELECT 1 FROM `{self.table_id}` LIMIT 1")

    def current_rows(self, keys):
        if not keys:
            return []
        # DENSE_RANK preserves duplicate latest versions so the planner rejects them.
        columns = ", ".join(CUSTOMER_FIELDS)
        sql = f"""SELECT {columns} FROM `{self.table_id}`
            WHERE customer_id IN UNNEST(@keys)
            QUALIFY DENSE_RANK() OVER (PARTITION BY customer_id ORDER BY updated_at DESC) = 1"""
        return [dict(row) for row in self._query(sql, [self.bq.ArrayQueryParameter("keys", "STRING", keys)])]

    def batch_rows(self, batch_id):
        columns = ", ".join(CUSTOMER_FIELDS)
        sql = f"SELECT {columns} FROM `{self.table_id}` WHERE batch_id = @batch_id"
        return [dict(row) for row in self._query(sql, [self.bq.ScalarQueryParameter("batch_id", "STRING", batch_id)])]

    def append(self, batch_id, payload, job_id):
        from google.api_core.exceptions import Conflict, NotFound
        self._check_incarnation()
        if not payload or not job_id:
            raise ValueError("Nonempty append requires a deterministic job ID")
        if any(set(row) != set(CUSTOMER_FIELDS) for row in payload):
            raise ValueError("Unexpected persisted customer payload fields")
        rows = [dict(row, batch_id=batch_id) for row in payload]
        try:
            job = self.client.get_job(job_id, project=self.project, location="US")
        except NotFound:
            config = self.bq.LoadJobConfig(write_disposition="WRITE_APPEND", create_disposition="CREATE_NEVER",
                                           max_bad_records=0, ignore_unknown_values=False,
                                           autodetect=False, schema=[self.bq.SchemaField(name, kind, mode="REQUIRED")
                                               for name, kind in zip(CUSTOMER_FIELDS + ("batch_id",), FIELD_TYPES + ("STRING",))])
            try:
                job = self.client.load_table_from_json(rows, self.table_id, job_id=job_id,
                                                       job_config=config, location="US", project=self.project)
            except Conflict:
                job = self.client.get_job(job_id, project=self.project, location="US")
        destination = self.bq.TableReference.from_string(self.table_id)
        if (not isinstance(job, self.bq.LoadJob) or job.job_id != job_id or job.destination != destination
                or job.write_disposition != "WRITE_APPEND"):
            raise ValueError("Recovered job does not match the requested append")
        job.result()  # terminal failures remain pending; do not mint a new job ID
        if job.output_rows != len(rows):
            raise ValueError("Append job row count mismatch")
        self._check_incarnation()
