from dataclasses import dataclass, field
from datetime import datetime

from src.ingestion import DATA_DIR, read_dataset
from src.schemas import PRIMARY_KEYS


@dataclass
class IncrementalResult:

    previous_watermark: datetime | None

    candidate_watermark: datetime | None

    inserts: list[dict] = field(default_factory=list)

    updates: list[dict] = field(default_factory=list)

    unchanged: list[dict] = field(default_factory=list)

    stale: list[dict] = field(default_factory=list)

    late_arrivals: list[dict] = field(default_factory=list)

    @property
    def records_to_load(self) -> list[dict]:

        return self.inserts + self.updates


def index_records(
    records: list[dict],
    primary_key: str,
) -> dict:

    indexed = {}

    for record in records:

        record_id = record[primary_key]

        if record_id in indexed:

            raise ValueError(
                f"Duplicate primary key: {record_id}"
            )

        indexed[record_id] = record

    return indexed


def get_watermark(
    records: list[dict],
    timestamp_field: str,
) -> datetime | None:

    return max(
        (
            record[timestamp_field]
            for record in records
        ),
        default=None,
    )


def detect_changes(
    existing_records: list[dict],
    incoming_records: list[dict],
    primary_key: str,
    timestamp_field: str,
) -> IncrementalResult:

    existing_index = index_records(
        existing_records,
        primary_key,
    )

    incoming_index = index_records(
        incoming_records,
        primary_key,
    )

    previous_watermark = get_watermark(
        existing_records,
        timestamp_field,
    )

    result = IncrementalResult(
        previous_watermark=previous_watermark,
        candidate_watermark=previous_watermark,
    )

    for record_id, incoming in incoming_index.items():

        incoming_timestamp = incoming[timestamp_field]

        existing = existing_index.get(record_id)

        if existing is None:

            result.inserts.append(incoming)

        else:

            existing_timestamp = existing[timestamp_field]

            if incoming_timestamp > existing_timestamp:

                result.updates.append(incoming)

            elif incoming_timestamp < existing_timestamp:

                result.stale.append(incoming)

                continue

            elif incoming == existing:

                result.unchanged.append(incoming)

                continue

            else:

                raise ValueError(
                    f"Conflicting record version: "
                    f"{record_id} at {incoming_timestamp}"
                )

        if (
            previous_watermark is not None
            and incoming_timestamp <= previous_watermark
        ):

            result.late_arrivals.append(incoming)

        if (
            result.candidate_watermark is None
            or incoming_timestamp > result.candidate_watermark
        ):

            result.candidate_watermark = incoming_timestamp

    return result


def apply_changes(
    existing_records: list[dict],
    changes: list[dict],
    primary_key: str,
) -> list[dict]:

    indexed = index_records(
        existing_records,
        primary_key,
    )

    for record in changes:

        indexed[record[primary_key]] = record

    return list(indexed.values())


def print_result(
    title: str,
    result: IncrementalResult,
) -> None:

    print("\n" + title)

    print("-" * 50)

    print(
        f"Previous watermark: "
        f"{result.previous_watermark}"
    )

    print(
        f"Candidate watermark: "
        f"{result.candidate_watermark}"
    )

    print(f"Inserts: {len(result.inserts):,}")

    print(f"Updates: {len(result.updates):,}")

    print(f"Unchanged: {len(result.unchanged):,}")

    print(f"Stale: {len(result.stale):,}")

    print(
        f"Late arrivals accepted: "
        f"{len(result.late_arrivals):,}"
    )

    print(
        f"Records to load: "
        f"{len(result.records_to_load):,}"
    )


def main() -> None:

    print("CommerceFlow Incremental Processing")

    print("=" * 50)

    dataset_name = "customers"

    primary_key = PRIMARY_KEYS[dataset_name]

    timestamp_field = "updated_at"

    baseline_records = read_dataset(dataset_name)

    incoming_records = read_dataset(
        dataset_name,
        data_dir=(
            DATA_DIR
            / "incremental"
            / "batch_001"
        ),
    )

    print(
        f"Baseline records: "
        f"{len(baseline_records):,}"
    )

    print(
        f"Incoming records: "
        f"{len(incoming_records):,}"
    )

    # First processing attempt

    first_result = detect_changes(
        existing_records=baseline_records,
        incoming_records=incoming_records,
        primary_key=primary_key,
        timestamp_field=timestamp_field,
    )

    print_result(
        "FIRST PROCESSING ATTEMPT",
        first_result,
    )

    assert len(first_result.inserts) == 10

    assert len(first_result.updates) == 5

    assert len(first_result.records_to_load) == 15

    # Simulate successful application of changes
    # to the current customer state.

    current_records = apply_changes(
        existing_records=baseline_records,
        changes=first_result.records_to_load,
        primary_key=primary_key,
    )

    print(
        f"Simulated current customers: "
        f"{len(current_records):,}"
    )

    print(
        f"Expected append-only history records: "
        f"{len(baseline_records) + len(first_result.records_to_load):,}"
    )

    assert len(current_records) == 1010

    # Simulate processing the same batch again.

    replay_result = detect_changes(
        existing_records=current_records,
        incoming_records=incoming_records,
        primary_key=primary_key,
        timestamp_field=timestamp_field,
    )

    print_result(
        "SECOND PROCESSING ATTEMPT - REPLAY",
        replay_result,
    )

    assert len(replay_result.inserts) == 0

    assert len(replay_result.updates) == 0

    assert len(replay_result.unchanged) == 15

    assert len(replay_result.records_to_load) == 0

    print("\n" + "=" * 50)

    print("All incremental processing checks passed.")


if __name__ == "__main__":
    main()