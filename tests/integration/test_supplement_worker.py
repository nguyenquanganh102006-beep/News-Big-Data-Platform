from datetime import date
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock
import polars as pl

from scripts.backfill.supplement_queue import ready
from scripts.backfill.supplement_worker import plan, publish, prepare


class SupplementTests(TestCase):
    def test_wait_for_clean_exit(self):
        status = {"state": "complete"}
        self.assertTrue(ready(status, False, 0))
        self.assertFalse(ready(status, True, 0))
        self.assertFalse(ready(status, False, 1))
        self.assertFalse(ready({"state": "error"}, False, 0))
        self.assertFalse(ready(dict(status, pending_days=["2026-01-01"]), False, 0))

    def test_changed_days_with_existing_successors_only(self):
        days = [date(2026, 1, d) for d in (1, 2, 4, 5, 7)]
        self.assertEqual(
            [(day.day, revisit) for _, day, revisit in plan({"2026-01-01": 5}, days)],
            [(1, False), (2, True), (4, True)],
        )

    def test_publish_append_retry_and_integrity(self):
        day = "2026-01-01"
        storage = Mock()
        entries = [("first", dict(observation="history-v4/old"))]
        storage.manifests.side_effect = lambda *_: entries
        storage.rows.return_value = [dict(article_key="old")]

        def put(layer, partition, observation, rows):
            entries.append(("second", dict(observation=observation)))
            return "second"

        storage.publish.side_effect = put
        runner = SimpleNamespace(pl=pl, normalized_bronze=lambda row: row)
        with TemporaryDirectory() as directory:
            file = Path(directory) / "daily.parquet"
            pl.DataFrame(
                {"article_key": ["new"], "pub_date": [day + "T00:00:00+00:00"]}
            ).write_parquet(file)
            delta = dict(daily={day: 1}, checksums={day: sha256(file.read_bytes()).hexdigest()})
            for _ in range(2):
                self.assertEqual(publish(runner, delta, storage, file, day, 2)[0], {"new", "old"})
            storage.publish.assert_called_once()
            file.write_bytes(b"changed")
            with self.assertRaises(ValueError):
                publish(runner, delta, storage, file, day, 2)

    def test_new_checkpoint_separate_and_immutable(self):
        day = "2026-01-01"
        prior = dict(
            database="live",
            root="/history",
            contract="v4",
            processing="hash",
            enrich=False,
            revision=4,
            metrics=dict(silver=2),
            completed={day: dict(unique=2)},
            state="complete",
        )
        delta = dict(daily={day: 1}, unique_articles=1, checksums={day: "abc"})
        with TemporaryDirectory() as directory:
            folder = Path(directory)
            prepare(folder, prior, delta, Mock(now=lambda: "now"))
            self.assertEqual(
                json.loads((folder / "inventory.json").read_bytes())["unique_articles"], 3
            )
            self.assertEqual(prior["completed"][day]["unique"], 2)
            with self.assertRaises(ValueError):
                prepare(folder, prior, dict(delta, checksums={day: "other"}), Mock())
