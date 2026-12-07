import hashlib
import sqlite3

from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from src.ingestion import DATA_DIR, read_dataset
from src.incremental_processing import detect_changes


METADATA_DB = (
    DATA_DIR / "incremental" / "metadata.sqlite3"
)


def utc_now() -> str:

    return datetime.now(timezone.utc).isoformat()


def timestamp_text(value: datetime) -> str:

    if value.tzinfo is None:

        raise ValueError(
            "Timezone-aware timestamp required."
        )

    return value.astimezone(
        timezone.utc
    ).isoformat(timespec="microseconds")


class MetadataStore:

    def __init__(
        self,
        db_path: Path = METADATA_DB,
    ):

        self.db_path = Path(db_path)

        self.db_path.parent.mkdir(
            parents=True,
            exist_ok=True,
        )

        self.initialize()


    @contextmanager
    def connection(self):

        conn = sqlite3.connect(
            self.db_path,
            timeout=30,
        )

        conn.row_factory = sqlite3.Row

        try:

            conn.execute("PRAGMA foreign_keys = ON")

            with conn:

                yield conn

        finally:

            conn.close()


    def initialize(self) -> None:

        with self.connection() as conn:

            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS dataset_state (
                    target_id TEXT PRIMARY KEY,
                    watermark TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS ingestion_batches (
                    target_id TEXT NOT NULL,
                    batch_id TEXT NOT NULL,
                    checksum TEXT NOT NULL,
                    job_id TEXT NOT NULL UNIQUE,
                    status TEXT NOT NULL
                        CHECK (status IN ('PENDING', 'SUCCESS')),
                    record_count INTEGER NOT NULL
                        CHECK (record_count > 0),
                    previous_watermark TEXT NOT NULL,
                    candidate_watermark TEXT NOT NULL,
                    started_at TEXT NOT NULL,
                    completed_at TEXT,

                    PRIMARY KEY (target_id, batch_id),

                    FOREIGN KEY (target_id)
                        REFERENCES dataset_state(target_id)
                );

                CREATE UNIQUE INDEX IF NOT EXISTS
                    one_pending_batch_per_target
                ON ingestion_batches(target_id)
                WHERE status = 'PENDING';
                """
            )


    def initialize_dataset(
        self,
        target_id: str,
        watermark: datetime,
    ) -> None:

        with self.connection() as conn:

            conn.execute(
                """
                INSERT OR IGNORE INTO dataset_state (
                    target_id,
                    watermark,
                    updated_at
                )
                VALUES (?, ?, ?)
                """,
                (
                    target_id,
                    timestamp_text(watermark),
                    utc_now(),
                ),
            )


    def get_watermark(
        self,
        target_id: str,
    ) -> datetime:

        with self.connection() as conn:

            row = conn.execute(
                """
                SELECT watermark
                FROM dataset_state
                WHERE target_id = ?
                """,
                (target_id,),
            ).fetchone()

        if row is None:

            raise ValueError(
                f"Unknown target: {target_id}"
            )

        return datetime.fromisoformat(
            row["watermark"]
        )


    def get_batch(
        self,
        target_id: str,
        batch_id: str,
    ) -> dict | None:

        with self.connection() as conn:

            row = conn.execute(
                """
                SELECT *
                FROM ingestion_batches
                WHERE target_id = ?
                  AND batch_id = ?
                """,
                (target_id, batch_id),
            ).fetchone()

        return dict(row) if row else None


    def register_batch(
        self,
        target_id: str,
        batch_id: str,
        checksum: str,
        job_id: str,
        record_count: int,
        previous_watermark: datetime,
        candidate_watermark: datetime,
    ) -> str:

        previous = timestamp_text(
            previous_watermark
        )

        candidate = timestamp_text(
            candidate_watermark
        )

        if candidate < previous:

            raise ValueError(
                "Watermark cannot move backward."
            )

        if record_count <= 0:

            raise ValueError(
                "Batch must contain records."
            )

        with self.connection() as conn:

            conn.execute("BEGIN IMMEDIATE")

            existing = conn.execute(
                """
                SELECT *
                FROM ingestion_batches
                WHERE target_id = ?
                  AND batch_id = ?
                """,
                (target_id, batch_id),
            ).fetchone()

            if existing is not None:

                if (
                    existing["checksum"] != checksum
                    or existing["job_id"] != job_id
                    or existing["record_count"] != record_count
                    or existing["previous_watermark"] != previous
                    or existing["candidate_watermark"] != candidate
                ):

                    raise ValueError(
                        "Existing batch metadata conflicts "
                        "with the requested batch."
                    )

                return existing["status"]

            state = conn.execute(
                """
                SELECT watermark
                FROM dataset_state
                WHERE target_id = ?
                """,
                (target_id,),
            ).fetchone()

            if state is None:

                raise ValueError(
                    f"Unknown target: {target_id}"
                )

            if state["watermark"] != previous:

                raise ValueError(
                    "Stored watermark does not match "
                    "the batch's previous watermark."
                )

            conn.execute(
                """
                INSERT INTO ingestion_batches (
                    target_id,
                    batch_id,
                    checksum,
                    job_id,
                    status,
                    record_count,
                    previous_watermark,
                    candidate_watermark,
                    started_at
                )
                VALUES (
                    ?, ?, ?, ?, 'PENDING', ?, ?, ?, ?
                )
                """,
                (
                    target_id,
                    batch_id,
                    checksum,
                    job_id,
                    record_count,
                    previous,
                    candidate,
                    utc_now(),
                ),
            )

        return "PENDING"


    def complete_batch(
        self,
        target_id: str,
        batch_id: str,
        job_id: str,
        verified_rows: int,
    ) -> None:

        with self.connection() as conn:

            conn.execute("BEGIN IMMEDIATE")

            batch = conn.execute(
                """
                SELECT *
                FROM ingestion_batches
                WHERE target_id = ?
                  AND batch_id = ?
                """,
                (target_id, batch_id),
            ).fetchone()

            if batch is None:

                raise ValueError(
                    "Batch has not been registered."
                )

            if batch["job_id"] != job_id:

                raise ValueError(
                    "Load job ID mismatch."
                )

            if batch["record_count"] != verified_rows:

                raise ValueError(
                    "Verified row count mismatch."
                )

            if batch["status"] == "SUCCESS":

                return

            completed_at = utc_now()

            cursor = conn.execute(
                """
                UPDATE dataset_state
                SET watermark = ?,
                    updated_at = ?
                WHERE target_id = ?
                  AND watermark = ?
                """,
                (
                    batch["candidate_watermark"],
                    completed_at,
                    target_id,
                    batch["previous_watermark"],
                ),
            )

            if cursor.rowcount != 1:

                raise ValueError(
                    "Watermark changed unexpectedly."
                )

            conn.execute(
                """
                UPDATE ingestion_batches
                SET status = 'SUCCESS',
                    completed_at = ?
                WHERE target_id = ?
                  AND batch_id = ?
                """,
                (
                    completed_at,
                    target_id,
                    batch_id,
                ),
            )


def main() -> None:

    print("CommerceFlow Incremental Metadata")

    print("=" * 50)

    batch_id = "batch_001"

    batch_directory = (
        DATA_DIR / "incremental" / batch_id
    )

    baseline = read_dataset("customers")

    incoming = read_dataset(
        "customers",
        data_dir=batch_directory,
    )

    result = detect_changes(
        existing_records=baseline,
        incoming_records=incoming,
        primary_key="customer_id",
        timestamp_field="updated_at",
    )

    checksum = hashlib.sha256(
        (batch_directory / "customers.csv").read_bytes()
    ).hexdigest()

    target_id = "local_demo.customers_history"

    job_id = f"demo_customers_{checksum[:24]}"

    # Use a temporary database so the simulation
    # cannot modify real warehouse metadata.

    with TemporaryDirectory() as temp_dir:

        db_path = (
            Path(temp_dir) / "metadata.sqlite3"
        )

        store = MetadataStore(db_path)

        store.initialize_dataset(
            target_id,
            result.previous_watermark,
        )

        print("\nSTEP 1: Initialize metadata")

        print(
            "Initial watermark:",
            store.get_watermark(target_id),
        )

        registration = {
            "target_id": target_id,
            "batch_id": batch_id,
            "checksum": checksum,
            "job_id": job_id,
            "record_count": len(
                result.records_to_load
            ),
            "previous_watermark": (
                result.previous_watermark
            ),
            "candidate_watermark": (
                result.candidate_watermark
            ),
        }

        print("\nSTEP 2: Register batch")

        status = store.register_batch(
            **registration
        )

        print("Batch status:", status)

        assert status == "PENDING"

        assert (
            store.get_watermark(target_id)
            == result.previous_watermark
        )

        print("\nSTEP 3: Verify persistence")

        # Reopen the same database using a new
        # MetadataStore instance.

        store = MetadataStore(db_path)

        batch = store.get_batch(
            target_id,
            batch_id,
        )

        assert batch["status"] == "PENDING"

        print("Recovered batch:", batch["batch_id"])

        print("Recovered status:", batch["status"])

        print(
            "Watermark:",
            store.get_watermark(target_id),
        )

        print("\nSTEP 4: Reject incorrect row count")

        try:

            store.complete_batch(
                target_id,
                batch_id,
                job_id,
                verified_rows=14,
            )

        except ValueError as error:

            print("Expected rejection:", error)

        else:

            raise AssertionError(
                "Invalid row count was accepted."
            )

        assert (
            store.get_watermark(target_id)
            == result.previous_watermark
        )

        assert (
            store.get_batch(
                target_id,
                batch_id,
            )["status"] == "PENDING"
        )

        print("Watermark preserved.")

        print("\nSTEP 5: Simulate successful load")

        store.complete_batch(
            target_id,
            batch_id,
            job_id,
            verified_rows=15,
        )

        print(
            "Batch status:",
            store.get_batch(
                target_id,
                batch_id,
            )["status"],
        )

        print(
            "Committed watermark:",
            store.get_watermark(target_id),
        )

        assert (
            store.get_watermark(target_id)
            == result.candidate_watermark
        )

        print("\nSTEP 6: Replay completed batch")

        status = store.register_batch(
            **registration
        )

        print("Recovered batch status:", status)

        assert status == "SUCCESS"

        store.complete_batch(
            target_id,
            batch_id,
            job_id,
            verified_rows=15,
        )

        assert (
            store.get_watermark(target_id)
            == result.candidate_watermark
        )

        print("Duplicate completion prevented.")

    print("\n" + "=" * 50)

    print(
        "All incremental metadata checks passed."
    )


if __name__ == "__main__":
    main()