"""Immutable customer CSV snapshots for V2, separate from the V1 pilot."""
import csv
import hashlib
import io
import re
from dataclasses import dataclass
from pathlib import Path

from src.incremental_v2 import index_customers


def batch_number(batch_id: str) -> int:
    if not re.fullmatch(r"batch_[0-9]{3,12}", batch_id):
        raise ValueError(f"Invalid batch ID: {batch_id}")
    number = int(batch_id[6:])
    if number < 1 or batch_id != f"batch_{number:03d}":
        raise ValueError(f"Noncanonical batch ID: {batch_id}")
    return number


def discover_batches(root: Path) -> list[Path]:
    """Sort available batches numerically; reject incomplete batch directories."""
    root = Path(root)
    if not root.is_dir() or root.is_symlink():
        raise ValueError(f"Invalid batch root: {root}")
    batches = []
    for path in root.iterdir():
        if not path.name.startswith("batch_"):
            continue
        batch_number(path.name)
        csv_path = path / "customers.csv"
        if path.is_symlink() or not path.is_dir() or csv_path.is_symlink() or not csv_path.is_file():
            raise ValueError(f"Incomplete or unsafe batch: {path.name}")
        batches.append(path)
    return sorted(batches, key=lambda path: batch_number(path.name))


@dataclass(frozen=True)
class CustomerBatch:
    batch_id: str
    checksum: str
    rows: tuple[dict, ...]


def read_customer_batch(path: Path) -> CustomerBatch:
    """Hash and parse the same byte snapshot; allow valid header-only batches."""
    from src.ingestion import validate_headers, validate_row

    path = Path(path)
    batch_number(path.name)
    file = path / "customers.csv"
    if path.is_symlink() or file.is_symlink() or not file.is_file():
        raise ValueError(f"Incomplete or unsafe batch: {path.name}")
    payload = file.read_bytes()
    reader = csv.DictReader(io.StringIO(payload.decode("utf-8"), newline=""), strict=True)
    if reader.fieldnames is None:
        raise ValueError("CSV header is missing")
    validate_headers("customers", reader.fieldnames)
    rows = []
    for row in reader:
        if None in row or any(value is None for value in row.values()):
            raise ValueError(f"Invalid column count at line {reader.line_num}")
        rows.append(validate_row("customers", row, reader.line_num))
    indexed = index_customers(rows)
    return CustomerBatch(path.name, hashlib.sha256(payload).hexdigest(),
                         tuple(indexed[key] for key in sorted(indexed)))
