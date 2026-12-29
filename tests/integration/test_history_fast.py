"""Exercise MongoDB history entrypoints without any live services."""

from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import Mock, patch

from scripts.backfill import history_launch, history_runner


class HistoryWorkerTests(TestCase):
    def test_preflight_validates_exact_worker_image_and_checkpoint(self):
        checkpoint = dict(
            processing="known", database=history_launch.DB, root=history_launch.PREFIX
        )
        with patch.object(history_launch, "docker", return_value="known") as docker:
            history_launch.validate_image("sha256:abc", checkpoint)
            self.assertIn("sha256:abc", docker.call_args.args)
            for change in (dict(processing="other"), dict(database="other"), dict(root="/other")):
                with self.assertRaisesRegex(RuntimeError, "Incompatible checkpoint"):
                    history_launch.validate_image("sha256:abc", dict(checkpoint, **change))

    def test_changed_processing_never_opens_mongo_or_writes_checkpoint(self):
        with TemporaryDirectory() as tmp:
            folder = Path(tmp)
            inventory = dict(unique_articles=1, daily={"2026-02-01": 1})
            (folder / "inventory.json").write_text(json.dumps(inventory))
            checkpoint = dict(
                processing="old",
                database="db",
                root="/live",
                contract=history_runner.BATCH_CONTRACT,
                inventory_sha256=sha256(json.dumps(inventory, sort_keys=True).encode()).hexdigest(),
                enrich=False,
            )
            original = json.dumps(checkpoint).encode()
            path = folder / "status.json"
            path.write_bytes(original)
            with (
                patch.object(history_runner, "version", return_value="new"),
                patch.object(history_runner, "mongo") as connect,
                self.assertRaisesRegex(RuntimeError, "Changed history input"),
            ):
                history_runner.main(["--database", "db", "--root", "/live", "--folder", tmp])
            connect.assert_not_called()
            self.assertEqual(path.read_bytes(), original)

    def test_previous_pilot_must_finish_before_grouping(self):
        with TemporaryDirectory() as tmp:
            folder = Path(tmp)
            (folder / "inventory.json").write_text("{}")
            inv = dict(daily={"2026-03-02": 2, "2026-03-01": 1})
            state = dict(completed={}, verified=["pilot/2026-03-02"], replay_verified=True)
            with (
                patch.object(history_runner, "GoldStore"),
                patch.object(history_runner, "grouped_execute") as grouped,
            ):
                history_runner.execute(folder, state, Mock(), Mock(), inv, Mock())
            grouped.assert_called_once()
            self.assertIs(grouped.call_args.args[0], history_runner)
