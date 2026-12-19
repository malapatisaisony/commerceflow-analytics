import unittest
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import MagicMock, patch
from types import SimpleNamespace

from src.incremental_manifest_v2 import BatchManifest
from src.validate_live_v2 import (
    EXPECTED, MARKER, PROJECT, prepare_batches, require_unlinked_billing,
    ensure_target, verify_run, check_billing,
)
from test_incremental_runner_v2 import FakeWarehouse


class Missing(Exception):
    pass


class Conflict(Exception):
    pass


class TestSandboxValidation(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.path = self.root / "manifest.sqlite3"

    def test_billing_gate(self):
        require_unlinked_billing({"projectId": PROJECT, "billingEnabled": False})
        for info in (
            {}, {"projectId": PROJECT}, {"projectId": PROJECT, "billingEnabled": "false"},
            {"projectId": "other", "billingEnabled": False},
            {"projectId": PROJECT, "billingEnabled": True},
            {"projectId": PROJECT, "billingEnabled": False, "billingAccountName": "billingAccounts/linked"},
        ):
            with self.subTest(info=info), self.assertRaises(RuntimeError):
                require_unlinked_billing(info)

    @patch("src.validate_live_v2.subprocess.run")
    @patch("src.validate_live_v2.shutil.which", return_value="gcloud")
    def test_cli_billing_success(self, which, run):
        run.return_value.stdout = '{"projectId":"commerceflow-analytics","billingEnabled":false,"billingAccountName":""}'
        check_billing()
        self.assertEqual(run.call_args.args[0][:5],
                         ["gcloud", "billing", "projects", "describe", PROJECT])
        self.assertTrue(run.call_args.kwargs["check"])

    @patch("src.validate_live_v2.subprocess.run")
    @patch("src.validate_live_v2.shutil.which", return_value="gcloud")
    def test_cli_billing_bad_response(self, which, run):
        for stdout in ("not JSON", "[]", '{"projectId":"commerceflow-analytics","billingEnabled":true}'):
            run.return_value.stdout = stdout
            with self.subTest(stdout=stdout), self.assertRaises((ValueError, RuntimeError)):
                check_billing()
        run.side_effect = subprocess.CalledProcessError(1, ["gcloud"])
        with self.assertRaises(subprocess.CalledProcessError):
            check_billing()

    @patch("src.validate_live_v2.subprocess.run")
    @patch("src.validate_live_v2.shutil.which", return_value=None)
    def test_cli_billing_unavailable(self, which, run):
        with self.assertRaisesRegex(RuntimeError, "not found"):
            check_billing()
        run.assert_not_called()

    def test_immutable_fixtures(self):
        batches = prepare_batches(self.root)
        self.assertEqual([len(b.rows) for b in batches], [2, 1, 2, 2, 0])
        self.assertEqual(batches, prepare_batches(self.root))
        file = self.root / "batch_001" / "customers.csv"
        file.write_bytes(file.read_bytes() + b"\n")
        with self.assertRaisesRegex(ValueError, "changed"):
            prepare_batches(self.root)

    def test_extra_batch_rejected(self):
        (self.root / "batch_006").mkdir()
        with self.assertRaisesRegex(ValueError, "Unexpected"):
            prepare_batches(self.root)

    def test_fixture_end_to_end_and_resume(self):
        batches = prepare_batches(self.root)
        warehouse = FakeWarehouse()
        counts = lambda: {k: len(v) for k, v in warehouse.history.items() if v}
        manifest = BatchManifest(self.path)
        initial, replay = verify_run(manifest, warehouse, batches, counts)
        self.assertEqual([r.status for r in initial], ["LOADED", "LOADED", "LOADED", "NOOP", "NOOP"])
        self.assertTrue(all(r.status == "REPLAY" for r in replay))
        self.assertEqual(len(warehouse.jobs), 3)
        resumed, _ = verify_run(BatchManifest(self.path), warehouse, batches, counts)
        self.assertTrue(all(r.status == "REPLAY" for r in resumed))
        self.assertEqual(len(warehouse.jobs), 3)

    def test_existing_marked_target_reused(self):
        client = MagicMock()
        client.get_dataset.return_value = SimpleNamespace(location="US", labels=MARKER)
        client.get_table.return_value = SimpleNamespace(labels=MARKER)
        self.assertEqual(ensure_target(client, MagicMock(), Missing, Conflict, self.path),
                         PROJECT + ".commerceflow_incremental_v2.customers_history")
        client.create_dataset.assert_not_called()
        client.create_table.assert_not_called()

    def test_wrong_dataset_refused(self):
        client = MagicMock()
        client.get_dataset.return_value = SimpleNamespace(location="EU", labels=MARKER)
        with self.assertRaises(RuntimeError):
            ensure_target(client, MagicMock(), Missing, Conflict, self.path)
        client.create_table.assert_not_called()

    def test_missing_table_with_existing_manifest_not_recreated(self):
        self.path.touch()
        client = MagicMock()
        client.get_dataset.return_value = SimpleNamespace(location="US", labels=MARKER)
        client.get_table.side_effect = Missing
        with self.assertRaisesRegex(RuntimeError, "manifest exists"):
            ensure_target(client, MagicMock(), Missing, Conflict, self.path)
        client.create_table.assert_not_called()

    def test_create_only_missing_marked_resources(self):
        client, bq = MagicMock(), MagicMock()
        client.get_dataset.side_effect = [Missing, SimpleNamespace(location="US", labels=MARKER)]
        client.get_table.side_effect = [Missing, SimpleNamespace(labels=MARKER)]
        ensure_target(client, bq, Missing, Conflict, self.path)
        client.create_dataset.assert_called_once()
        client.create_table.assert_called_once()
        self.assertEqual(bq.SchemaField.call_count, 10)
        self.assertEqual(bq.Dataset.return_value.location, "US")
        self.assertEqual(bq.Table.return_value.labels, MARKER)


if __name__ == "__main__":
    unittest.main()
