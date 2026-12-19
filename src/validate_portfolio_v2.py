"""Credential-free checks for committed portfolio artifacts, not live warehouse validation."""
import csv
import json
import math
import re
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def require(condition, message):
    if not condition:
        raise ValueError(message)


def csv_rows(path):
    with path.open(encoding="utf-8", newline="") as stream:
        return list(csv.DictReader(stream))


def validate(root=ROOT):
    docs = root / "docs"
    cohorts = csv_rows(docs / "cohort-retention.csv")
    monthly = csv_rows(docs / "monthly-retention.csv")
    benchmark = json.loads((docs / "benchmark-v2.json").read_text(encoding="utf-8"))
    evidence = json.loads((docs / "v2-validation-results.json").read_text(encoding="utf-8"))
    require(len(cohorts) == 364 and len(monthly) == 34, "Unexpected validated snapshot size")
    by_month = defaultdict(list)
    for row in cohorts:
        size, active = int(row["cohort_size"]), int(row["active_customers"])
        rate = float(row["retention_rate"])
        offset = int(row["month_offset"])
        require(0 <= offset <= 12 and 0 <= active <= size and size > 0
                and row["activity_month"] < row["observation_end"]
                and math.isclose(rate, active / size, rel_tol=0, abs_tol=1e-9),
                "Invalid cohort cell")
        by_month[row["cohort_month"]].append(offset)
    for offsets in by_month.values():
        require(sorted(offsets) == list(range(len(offsets))), "Cohort grid has gaps or duplicates")
    require(len({row["month"] for row in monthly}) == len(monthly), "Duplicate monthly grain")
    for row in monthly:
        require(int(row["active_customers"]) == int(row["new_customers"]) + int(row["returning_customers"]),
                "Monthly purchaser totals do not reconcile")
        previous, retained = int(row["previous_active_customers"]), int(row["retained_from_previous"])
        require(0 <= retained <= previous, "Invalid retained count")
        rate = row["monthly_retention_rate"]
        require((previous == 0 and rate == "") or (previous > 0 and rate != ""
                and math.isclose(float(rate), retained / previous, rel_tol=0, abs_tol=1e-9)),
                "Monthly rate does not reconcile")
    require(benchmark["baseline_customers"] == 100000 and benchmark["history_versions"] == 115000
            and benchmark["distinct_customers"] == 105000 and benchmark["replay_append_calls"] == 0,
            "Unexpected benchmark evidence")
    require(evidence["status"] == "PASS" and evidence["dbt_view_models"] == 12
            and evidence["dbt_data_tests"] == 79 and len(evidence["stages"]) == 8
            and all(s["status"] == "PASS" for s in evidence["stages"]), "V2 live evidence not successful")
    html = (docs / "cohort-retention.html").read_text(encoding="utf-8")
    require("Purchase retention" in html and "Not observed" in html, "Missing retention report")
    for link in re.findall(r"\]\(([^)]+)\)", (root / "README.md").read_text(encoding="utf-8")):
        if link.startswith(("https://", "http://", "#")):
            continue
        require((root / link.split("#", 1)[0]).exists(), f"Broken README relative link: {link}")
    print("PASS: 364 cohort cells, 34 months, local benchmark, 8 live stages, README links")


if __name__ == "__main__":
    validate()
