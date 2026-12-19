"""Independent purchase-retention reference, guarded BigQuery validation and exports."""
import argparse
import csv
import math
from collections import defaultdict
from datetime import date
from pathlib import Path

MODELS = ("int_customer_purchase_month_v2", "mart_customer_cohort_retention_v2",
          "mart_monthly_purchase_retention_v2")
COHORT_FIELDS = ("cohort_month", "activity_month", "month_offset", "observation_end",
                 "cohort_size", "active_customers", "retention_rate")
MONTH_FIELDS = ("month", "observation_end", "active_customers", "new_customers",
                "returning_customers", "retained_from_previous", "previous_active_customers",
                "monthly_retention_rate")


def month_index(day):
    return day.year * 12 + day.month - 1


def month_date(index):
    year, month = divmod(index, 12)
    return date(year, month + 1, 1)


def compute_cohorts(orders):
    """Use independent Python set arithmetic, not warehouse aggregate results."""
    orders = list(orders)
    if not orders:
        raise ValueError("No source orders to establish observation cutoff")
    end = month_index(max(r["order_date"] for r in orders))
    active = defaultdict(set)
    for row in orders:
        month = month_index(row["order_date"])
        if row["is_purchase"] and month < end:
            if not row["customer_id"]:
                raise ValueError("Purchasing order has no customer")
            active[month].add(row["customer_id"])
    first = {}
    for m in sorted(active):
        for key in active[m]:
            first.setdefault(key, m)
    cohorts = defaultdict(set)
    for key, m in first.items():
        cohorts[m].add(key)
    cohort_rows, monthly_rows, activity_rows = [], [], []
    cutoff = month_date(end)
    for m, keys in sorted(cohorts.items()):
        for offset in range(min(13, end - m)):
            size, count = len(keys), len(keys & active.get(m + offset, set()))
            cohort_rows.append(dict(zip(COHORT_FIELDS, (
                month_date(m), month_date(m + offset), offset, cutoff, size, count, count / size))))
    for m, keys in sorted(active.items()):
        for key in sorted(keys):
            activity_rows.append(dict(customer_id=key, purchase_month=month_date(m),
                                      cohort_month=month_date(first[key]), observation_end=cutoff))
    for m in range(min(active, default=end), end):
        keys, previous = active.get(m, set()), active.get(m - 1, set())
        new = len(cohorts.get(m, set()))
        retained = len(keys & previous)
        monthly_rows.append(dict(zip(MONTH_FIELDS, (
            month_date(m), cutoff, len(keys), new, len(keys) - new, retained, len(previous),
            retained / len(previous) if previous else None))))
    return activity_rows, cohort_rows, monthly_rows


def reconcile(expected, actual, keys):
    def index(rows):
        result = {}
        for row in rows:
            key = tuple(row[k] for k in keys)
            if key in result:
                raise ValueError(f"Duplicate result grain: {key}")
            result[key] = row
        return result
    left, right = index(expected), index(actual)
    if left.keys() != right.keys():
        raise ValueError(f"Result keys differ: missing={len(left.keys()-right.keys())}, extra={len(right.keys()-left.keys())}")
    for key, row in left.items():
        for field, value in row.items():
            actual_value = right[key][field]
            equal = (actual_value is not None and math.isclose(value, float(actual_value),
                     rel_tol=0, abs_tol=1e-9)) if isinstance(value, float) else actual_value == value
            if not equal:
                raise ValueError(f"Mismatch {field} at {key}: expected {value}, got {actual_value}")


def guarded_client(preflight=False):
    from google.cloud import bigquery
    from google.api_core.exceptions import NotFound
    from src.validate_live_v2 import PROJECT, MARKER, check_billing
    from src.incremental_bigquery_v2 import DATASET, MAX_BYTES_BILLED
    check_billing()
    client = bigquery.Client(project=PROJECT, location="US")
    dataset = client.get_dataset(f"{PROJECT}.{DATASET}")
    if dataset.location.upper() != "US" or any((dataset.labels or {}).get(k) != v for k, v in MARKER.items()):
        raise RuntimeError("V2 dataset ownership/location not verified")
    prefix = f"{PROJECT}.{DATASET}"
    if preflight:
        client.get_table(f"{prefix}.fact_orders_asof_analytics_v2")
        for model in MODELS:
            try:
                table = client.get_table(f"{prefix}.{model}")
            except NotFound:
                continue
            if table.table_type != "VIEW":
                raise RuntimeError(f"Refusing to overwrite non-view object: {model}")
    def query(sql):
        config = bigquery.QueryJobConfig(maximum_bytes_billed=MAX_BYTES_BILLED)
        return [dict(r) for r in client.query(sql, job_config=config).result()]
    return query, prefix, PROJECT


def write_csv(path, fields, rows):
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def render_dashboard(cohorts, monthly):
    """Self-contained verified data snapshot, no external JS or tracking."""
    if not cohorts or not monthly:
        raise ValueError("No eligible cohort results")
    by_cohort = defaultdict(dict)
    for r in cohorts:
        by_cohort[r["cohort_month"]][r["month_offset"]] = r
    cutoff = monthly[0]["observation_end"]
    unique = sum(r["new_customers"] for r in monthly)
    cells = []
    for cohort, offsets in sorted(by_cohort.items()):
        values = []
        for offset in range(13):
            row = offsets.get(offset)
            if row is None:
                values.append('<td class="missing" aria-label="Not observed">—</td>')
            else:
                rate = row["retention_rate"]
                light = round(98 - 62 * rate)
                foreground = "#fff" if light < 55 else "#173333"
                values.append(f'<td style="background:hsl(172 55% {light}%);color:{foreground}" '
                              f'title="{row["active_customers"]} of {row["cohort_size"]} purchasers">'
                              f'{rate:.0%}</td>')
        cells.append(f'<tr><th scope="row">{cohort:%Y-%m}</th><td>{offsets[0]["cohort_size"]:,}</td>'
                     + "".join(values) + "</tr>")
    monthly_cells = []
    for r in monthly:
        rate = r["monthly_retention_rate"]
        label = "N/A" if rate is None else f"{rate:.1%}"
        monthly_cells.append(f'<tr><th scope="row">{r["month"]:%Y-%m}</th>'
                             + "".join(f'<td>{r[field]:,}</td>' for field in MONTH_FIELDS[2:7])
                             + f'<td>{label}</td></tr>')
    headers = "".join(f"<th>M{i}</th>" for i in range(13))
    return f"""<!doctype html>
<html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width">
<title>CommerceFlow | Purchase retention</title>
<style>
*{{box-sizing:border-box}}body{{margin:0;background:#f3f6f8;color:#193238;font:15px system-ui,sans-serif}}
main{{max-width:1200px;margin:auto;padding:32px 18px}}h1{{font-size:30px;margin:0}}h2{{margin:0 0 12px}}
p{{line-height:1.6;color:#42575e}}.cards{{display:flex;gap:14px;flex-wrap:wrap;margin:24px 0}}
.card,section{{background:white;border:1px solid #dce4e7;border-radius:12px;padding:20px}}
.card{{flex:1;min-width:175px}}.metric{{font-size:28px;font-weight:750;display:block;margin-top:8px}}
section{{margin:18px 0}}.scroll{{overflow:auto}}table{{border-collapse:separate;border-spacing:3px;width:100%;font-variant-numeric:tabular-nums}}
th,td{{padding:8px;text-align:center;white-space:nowrap;border-radius:4px}}thead th{{background:#ecf2f3}}
tbody th{{text-align:left}}.missing{{background:#f3f6f8;color:#76878a}}.monthly td{{border-bottom:1px solid #e8eff0}}
</style><main><h1>Purchase retention</h1><p>CommerceFlow Analytics · Synthetic order data · Excludes the final potentially incomplete calendar month.</p>
<div class="cards"><div class="card">Purchasers in complete months<span class="metric">{unique:,}</span></div>
<div class="card">Purchase cohorts<span class="metric">{len(by_cohort)}</span></div>
<div class="card">Observation cutoff (exclusive)<span class="metric">{cutoff:%b %Y}</span></div></div>
<section><h2>First-purchase cohorts</h2><p>Share of each cohort purchasing again in month M0–M12. A dash means not yet observed; 0% means observed without activity.</p>
<div class="scroll"><table><thead><tr><th>Cohort</th><th>Size</th>{headers}</tr></thead><tbody>{''.join(cells)}</tbody></table></div></section>
<section><h2>Monthly purchasing activity</h2><p>Returning purchasers have purchased in any earlier month. Consecutive-month retention divides purchasers active in both months by purchasers active in the prior month.</p>
<div class="scroll"><table class="monthly"><thead><tr><th>Month</th><th>Active</th><th>New</th><th>Returning</th><th>Retained from previous</th><th>Previous active</th><th>Retention</th></tr></thead><tbody>{''.join(monthly_cells)}</tbody></table></div></section>
</main></html>
"""


def main():
    parser = argparse.ArgumentParser()
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--preflight", action="store_true")
    group.add_argument("--export", action="store_true")
    args = parser.parse_args()
    query, prefix, project = guarded_client(args.preflight)
    if args.preflight:
        print("PASS: guarded cohort target and source fact verified")
        return
    orders = query(f"SELECT customer_id, order_date, is_purchase FROM `{project}.commerceflow_analytics.fact_orders`")
    activity, cohorts, monthly = compute_cohorts(orders)
    if not (activity and cohorts and monthly):
        raise RuntimeError("No eligible cohort data")
    for model, expected, key in zip(MODELS, (activity, cohorts, monthly),
                                   (("customer_id", "purchase_month"), ("cohort_month", "month_offset"), ("month",))):
        actual = query(f"SELECT * FROM `{prefix}.{model}`")
        reconcile(expected, actual, key)
        print(f"PASS: {model} independently reconciled ({len(expected)} rows)")
    output = Path(__file__).resolve().parents[1] / "docs"
    output.mkdir(exist_ok=True)
    write_csv(output / "cohort-retention.csv", COHORT_FIELDS, cohorts)
    write_csv(output / "monthly-retention.csv", MONTH_FIELDS, monthly)
    (output / "cohort-retention.html").write_bytes(render_dashboard(cohorts, monthly).encode("utf-8"))
    print(f"Verified {len(orders)} source orders; {len(cohorts)} cohort cells; {len(monthly)} observed months.")
    print("LIVE COHORT RECONCILIATION PASSED; dashboard and CSV exports saved in docs/")


if __name__ == "__main__":
    main()
