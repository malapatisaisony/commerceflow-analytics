"""Pure planning for customer change batches; no cloud or metadata side effects."""

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Mapping, Iterable

Record = Mapping[str, object]


def utc(value: object) -> datetime:
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise ValueError("updated_at must be a timezone-aware datetime")
    return value.astimezone(timezone.utc)


def index_customers(rows: Iterable[Record]) -> dict[str, dict]:
    indexed = {}
    for row in rows:
        key = row.get("customer_id")
        if not isinstance(key, str) or not key.strip():
            raise ValueError("customer_id must be a nonempty string")
        if key in indexed:
            raise ValueError(f"Duplicate customer_id: {key}")
        normalized = dict(row)
        normalized["updated_at"] = utc(row.get("updated_at"))
        indexed[key] = normalized
    return indexed


@dataclass(frozen=True)
class BatchPlan:
    previous_watermark: datetime | None
    candidate_watermark: datetime | None
    inserts: tuple[dict, ...]
    updates: tuple[dict, ...]
    unchanged: tuple[dict, ...]
    stale: tuple[dict, ...]
    late_arrivals: tuple[dict, ...]

    @property
    def records_to_load(self) -> tuple[dict, ...]:
        return self.inserts + self.updates


def plan_batch(
    incoming_rows: Iterable[Record],
    current_rows: Iterable[Record],
    *,
    global_watermark: datetime | None,
) -> BatchPlan:
    """Plan one validated batch against the latest rows for its keys only.

    The watermark comes from persistent target state, NOT the queried subset.
    A newer per-key version is accepted even below the global watermark.
    Older versions are classified as stale, not inserted retroactively.
    Equal-time conflicting payloads and duplicate keys fail the entire plan.
    The candidate watermark is a proposal; commit only after reconciliation.
    Caller must provide all available current rows for the incoming keys and
    serialize planning/loading for one target. No history or I/O is performed.
    """
    incoming = index_customers(incoming_rows)
    current = index_customers(current_rows)
    if not current.keys() <= incoming.keys():
        raise ValueError("Current rows must be restricted to incoming keys")
    previous = utc(global_watermark) if global_watermark is not None else None
    for row in current.values():
        if previous is None or row["updated_at"] > previous:
            raise ValueError("Current state is ahead of the committed watermark")
    candidate = previous
    inserts, updates, unchanged, stale, late = [], [], [], [], []
    for key in sorted(incoming):
        row = incoming[key]
        timestamp = row["updated_at"]
        existing = current.get(key)
        if existing is None:
            inserts.append(row)
        elif timestamp > existing["updated_at"]:
            updates.append(row)
        elif timestamp < existing["updated_at"]:
            stale.append(row)
            continue
        elif row == existing:
            unchanged.append(row)
            continue
        else:
            raise ValueError(f"Conflicting customer version: {key} at {timestamp.isoformat()}")
        if previous is not None and timestamp <= previous:
            late.append(row)
        if candidate is None or timestamp > candidate:
            candidate = timestamp
    return BatchPlan(previous, candidate, tuple(inserts), tuple(updates),
                     tuple(unchanged), tuple(stale), tuple(late))
