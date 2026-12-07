import sqlite3
import unittest

from datetime import date, datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

from google.cloud import bigquery
from google.api_core.exceptions import Conflict, NotFound

from src.generate_incremental_data import (
    generate_new_customers,
    generate_customer_updates,
    write_incremental_batch,
)

from src.incremental_processing import (
    detect_changes,
    apply_changes,
)

from src.incremental_metadata import MetadataStore

from src.load_incremental_bigquery import (
    index_history,
    get_or_submit_job,
)

from src.create_incremental_views import (
    build_expected_versions,
)

from src.create_incremental_warehouse import TABLE_ID


T1 = datetime(
    2026, 11, 1,
    tzinfo=timezone.utc,
)

T2 = datetime(
    2026, 11, 15,
    tzinfo=timezone.utc,
)

T3 = datetime(
    2026, 12, 1,
    tzinfo=timezone.utc,
)


def make_customer(
    number=1,
    timestamp=T1,
    segment="new",
):

    return {
        "customer_id": f"CUST-{number:06d}",
        "first_name": "Test",
        "last_name": "Customer",
        "email": f"customer{number}@example.invalid",
        "signup_date": date(2026, 1, 1),
        "country": "United States",
        "state": "NY",
        "customer_segment": segment,
        "updated_at": timestamp,
    }


class TestIncrementalGeneration(unittest.TestCase):

    def test_generate_new_customers(self):

        baseline = [
            make_customer(number)
            for number in range(1, 6)
        ]

        rows = generate_new_customers(baseline)

        self.assertEqual(len(rows), 10)

        self.assertEqual(
            rows[0]["customer_id"],
            "CUST-000006",
        )

        self.assertEqual(
            rows[-1]["customer_id"],
            "CUST-000015",
        )

        self.assertEqual(
            len({
                row["customer_id"]
                for row in rows
            }),
            10,
        )


    def test_generate_customer_updates(self):

        baseline = [
            make_customer(number)
            for number in range(1, 6)
        ]

        updates = generate_customer_updates(
            baseline
        )

        self.assertEqual(len(updates), 5)

        for original, updated in zip(
            baseline,
            updates,
        ):

            self.assertEqual(
                original["customer_id"],
                updated["customer_id"],
            )

            self.assertEqual(
                original["customer_segment"],
                "new",
            )

            self.assertEqual(
                updated["customer_segment"],
                "regular",
            )

            self.assertGreater(
                datetime.fromisoformat(
                    updated["updated_at"]
                ),
                original["updated_at"],
            )


    def test_batch_immutability(self):

        rows = [make_customer()]

        with TemporaryDirectory() as directory:

            with patch(
                "src.generate_incremental_data."
                "INCREMENTAL_DIR",
                Path(directory),
            ):

                path1, checksum1 = (
                    write_incremental_batch(rows)
                )

                path2, checksum2 = (
                    write_incremental_batch(rows)
                )

                self.assertEqual(path1, path2)

                self.assertEqual(
                    checksum1,
                    checksum2,
                )

                original_bytes = path1.read_bytes()

                changed_rows = [
                    make_customer(
                        segment="loyal"
                    )
                ]

                with self.assertRaises(ValueError):

                    write_incremental_batch(
                        changed_rows
                    )

                self.assertEqual(
                    path1.read_bytes(),
                    original_bytes,
                )


class TestIncrementalProcessing(unittest.TestCase):

    def detect(self, existing, incoming):

        return detect_changes(
            existing_records=existing,
            incoming_records=incoming,
            primary_key="customer_id",
            timestamp_field="updated_at",
        )


    def test_insert_and_update_detection(self):

        existing = [make_customer()]

        incoming = [
            make_customer(
                timestamp=T3,
                segment="regular",
            ),
            make_customer(
                number=2,
                timestamp=T3,
            ),
        ]

        result = self.detect(
            existing,
            incoming,
        )

        self.assertEqual(len(result.inserts), 1)

        self.assertEqual(len(result.updates), 1)

        self.assertEqual(
            len(result.records_to_load),
            2,
        )

        self.assertEqual(
            result.previous_watermark,
            T1,
        )

        self.assertEqual(
            result.candidate_watermark,
            T3,
        )


    def test_replayed_batch_is_unchanged(self):

        existing = [make_customer()]

        incoming = [
            make_customer(
                timestamp=T3,
                segment="regular",
            ),
            make_customer(
                number=2,
                timestamp=T3,
            ),
        ]

        result = self.detect(
            existing,
            incoming,
        )

        current = apply_changes(
            existing,
            result.records_to_load,
            "customer_id",
        )

        replay = self.detect(
            current,
            incoming,
        )

        self.assertEqual(
            len(replay.unchanged),
            2,
        )

        self.assertEqual(
            len(replay.records_to_load),
            0,
        )


    def test_late_arrival_is_accepted(self):

        existing = [
            make_customer(timestamp=T3)
        ]

        incoming = [
            make_customer(
                number=2,
                timestamp=T2,
            )
        ]

        result = self.detect(
            existing,
            incoming,
        )

        self.assertEqual(
            len(result.inserts),
            1,
        )

        self.assertEqual(
            len(result.late_arrivals),
            1,
        )

        self.assertEqual(
            result.candidate_watermark,
            T3,
        )


    def test_stale_version_is_rejected(self):

        existing = [
            make_customer(timestamp=T3)
        ]

        incoming = [
            make_customer(timestamp=T1)
        ]

        result = self.detect(
            existing,
            incoming,
        )

        self.assertEqual(
            len(result.stale),
            1,
        )

        self.assertEqual(
            result.records_to_load,
            [],
        )


    def test_conflicting_version_raises_error(self):

        existing = [
            make_customer(segment="new")
        ]

        incoming = [
            make_customer(segment="loyal")
        ]

        with self.assertRaises(ValueError):

            self.detect(
                existing,
                incoming,
            )


    def test_duplicate_incoming_keys_rejected(self):

        existing = [make_customer()]

        incoming = [
            make_customer(number=2),
            make_customer(number=2),
        ]

        with self.assertRaises(ValueError):

            self.detect(
                existing,
                incoming,
            )


    def test_duplicate_existing_keys_rejected(self):

        existing = [
            make_customer(),
            make_customer(),
        ]

        with self.assertRaises(ValueError):

            self.detect(existing, [])


class TestIncrementalMetadata(unittest.TestCase):

    def setUp(self):

        self.temp = TemporaryDirectory()

        self.addCleanup(self.temp.cleanup)

        self.db_path = (
            Path(self.temp.name)
            / "metadata.sqlite3"
        )

        self.store = MetadataStore(
            self.db_path
        )

        self.target_id = "test.customers_history"

        self.store.initialize_dataset(
            self.target_id,
            T1,
        )

        self.registration = {
            "target_id": self.target_id,
            "batch_id": "batch_001",
            "checksum": "a" * 64,
            "job_id": "test_job_001",
            "record_count": 15,
            "previous_watermark": T1,
            "candidate_watermark": T3,
        }


    def register(self):

        return self.store.register_batch(
            **self.registration
        )


    def complete(self, rows=15, job_id="test_job_001"):

        self.store.complete_batch(
            self.target_id,
            "batch_001",
            job_id,
            verified_rows=rows,
        )


    def test_pending_batch_persists(self):

        self.assertEqual(
            self.register(),
            "PENDING",
        )

        reopened = MetadataStore(
            self.db_path
        )

        batch = reopened.get_batch(
            self.target_id,
            "batch_001",
        )

        self.assertEqual(
            batch["status"],
            "PENDING",
        )

        self.assertEqual(
            reopened.get_watermark(
                self.target_id
            ),
            T1,
        )


    def test_completion_and_replay(self):

        self.register()

        self.complete()

        self.assertEqual(
            self.store.get_watermark(
                self.target_id
            ),
            T3,
        )

        self.assertEqual(
            self.register(),
            "SUCCESS",
        )

        self.complete()

        self.assertEqual(
            self.store.get_watermark(
                self.target_id
            ),
            T3,
        )


    def test_wrong_row_count_preserves_watermark(self):

        self.register()

        with self.assertRaises(ValueError):

            self.complete(rows=14)

        self.assertEqual(
            self.store.get_watermark(
                self.target_id
            ),
            T1,
        )

        self.assertEqual(
            self.store.get_batch(
                self.target_id,
                "batch_001",
            )["status"],
            "PENDING",
        )


    def test_wrong_job_id_rejected(self):

        self.register()

        with self.assertRaises(ValueError):

            self.complete(
                job_id="wrong_job"
            )

        self.assertEqual(
            self.store.get_watermark(
                self.target_id
            ),
            T1,
        )


    def test_conflicting_batch_checksum_rejected(self):

        self.register()

        changed = {
            **self.registration,
            "checksum": "b" * 64,
        }

        with self.assertRaises(ValueError):

            self.store.register_batch(
                **changed
            )


    def test_only_one_pending_batch_per_target(self):

        self.register()

        second_batch = {
            **self.registration,
            "batch_id": "batch_002",
            "job_id": "test_job_002",
        }

        with self.assertRaises(
            sqlite3.IntegrityError
        ):

            self.store.register_batch(
                **second_batch
            )


    def test_watermark_cannot_move_backward(self):

        registration = {
            **self.registration,
            "previous_watermark": T3,
            "candidate_watermark": T1,
        }

        with self.assertRaises(ValueError):

            self.store.register_batch(
                **registration
            )


class TestIncrementalBigQuery(unittest.TestCase):

    def setUp(self):

        self.client = Mock(
            spec=bigquery.Client
        )

        self.table = Mock(
            spec=bigquery.Table
        )

        self.table.reference = (
            bigquery.TableReference.from_string(
                TABLE_ID
            )
        )

        self.job_id = "test_incremental_job"

        self.payload = [
            {"customer_id": "CUST-000001"}
        ]

        self.job = Mock(
            spec=bigquery.LoadJob
        )

        self.job.job_id = self.job_id

        self.job.destination = (
            self.table.reference
        )

        self.job.write_disposition = (
            bigquery.WriteDisposition.WRITE_APPEND
        )

        self.job.output_rows = 1


    def run_job(self):

        return get_or_submit_job(
            client=self.client,
            table=self.table,
            payload=self.payload,
            job_id=self.job_id,
            allow_submission=True,
        )


    def test_duplicate_history_version_rejected(self):

        rows = [
            make_customer(),
            make_customer(),
        ]

        with self.assertRaises(ValueError):

            index_history(rows)


    def test_existing_job_recovery(self):

        self.client.get_job.return_value = (
            self.job
        )

        result = self.run_job()

        self.assertIs(result, self.job)

        self.client.load_table_from_json\
            .assert_not_called()

        self.job.result.assert_called_once()


    def test_new_append_job_submission(self):

        self.client.get_job.side_effect = (
            NotFound("Job not found")
        )

        self.client.load_table_from_json\
            .return_value = self.job

        result = self.run_job()

        self.assertIs(result, self.job)

        self.client.load_table_from_json\
            .assert_called_once()

        kwargs = (
            self.client.load_table_from_json
            .call_args.kwargs
        )

        self.assertEqual(
            kwargs["job_id"],
            self.job_id,
        )

        self.assertEqual(
            kwargs["job_config"].write_disposition,
            bigquery.WriteDisposition.WRITE_APPEND,
        )

        self.assertEqual(
            kwargs["job_config"].create_disposition,
            bigquery.CreateDisposition.CREATE_NEVER,
        )


    def test_duplicate_job_conflict_recovery(self):

        self.client.get_job.side_effect = [
            NotFound("Job not found"),
            self.job,
        ]

        self.client.load_table_from_json\
            .side_effect = Conflict(
                "Duplicate job ID"
            )

        result = self.run_job()

        self.assertIs(result, self.job)

        self.assertEqual(
            self.client.get_job.call_count,
            2,
        )

        self.client.load_table_from_json\
            .assert_called_once()


    def test_failed_job_propagates_error(self):

        self.client.get_job.return_value = (
            self.job
        )

        self.job.result.side_effect = (
            RuntimeError("Load failed")
        )

        with self.assertRaises(RuntimeError):

            self.run_job()

        self.client.load_table_from_json\
            .assert_not_called()


    def test_incorrect_job_output_rows_rejected(self):

        self.client.get_job.return_value = (
            self.job
        )

        self.job.output_rows = 0

        with self.assertRaises(RuntimeError):

            self.run_job()


class TestSCDType2(unittest.TestCase):

    def test_historical_validity_intervals(self):

        history = [
            make_customer(
                timestamp=T1,
                segment="new",
            ),
            make_customer(
                timestamp=T2,
                segment="regular",
            ),
            make_customer(
                timestamp=T3,
                segment="loyal",
            ),
        ]

        versions, current = (
            build_expected_versions(history)
        )

        self.assertEqual(len(versions), 3)

        self.assertEqual(len(current), 1)

        self.assertEqual(
            versions[0]["valid_to"],
            T2,
        )

        self.assertEqual(
            versions[1]["valid_to"],
            T3,
        )

        self.assertFalse(
            versions[0]["is_current"]
        )

        self.assertTrue(
            versions[2]["is_current"]
        )

        self.assertIsNone(
            versions[2]["valid_to"]
        )

        self.assertEqual(
            current[0]["customer_segment"],
            "loyal",
        )


    def test_one_current_version_per_customer(self):

        history = [
            make_customer(
                number=1,
                timestamp=T3,
                segment="regular",
            ),
            make_customer(
                number=2,
                timestamp=T2,
            ),
            make_customer(
                number=1,
                timestamp=T1,
            ),
        ]

        versions, current = (
            build_expected_versions(history)
        )

        self.assertEqual(len(versions), 3)

        self.assertEqual(len(current), 2)

        self.assertEqual(
            len({
                row["customer_id"]
                for row in current
            }),
            2,
        )

        self.assertEqual(
            sum(
                row["is_current"]
                for row in versions
            ),
            2,
        )


if __name__ == "__main__":
    unittest.main()