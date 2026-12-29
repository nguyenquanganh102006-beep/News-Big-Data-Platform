import gzip
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from phase7.profile_pilot_report import archive, sanitized
from phase7.profile_sweep import sweep


def source_run(run_id):
    return {
        "status": "passed", "run_id": run_id, "fixture_sha256": "same", "before_revision": 0,
        "fixture_rows": 1, "submission": {"messages": {"hidden_id": "hidden_key"},
            "manifests": ["hidden_manifest"], "started": "T0", "published": "T1"},
        "consistency": {"equal": True, "checked_memberships": {"hidden_event": {"equal": True}}},
        "stream": {"commits": {"hidden_id": {"article_key": "hidden_key", "revision": 1, "committed_at": "T2"}},
                   "first_observed_analytics": {"hidden_id": "T3"}, "expected": 1, "missing_message_ids": []},
    }


class PilotReportTest(unittest.TestCase):
    def test_missing_result_sample_blocks_export(self):
        raw = source_run("r1")
        raw["stream"]["first_observed_analytics"].clear()
        with self.assertRaises(ValueError):
            sanitized(raw, {"run_id": "r1"}, "same")

    def test_archive_full_sweep_and_exclude_payload(self):
        with TemporaryDirectory() as home:
            source, output = Path(home) / "raw", Path(home) / "public"
            source.mkdir()

            def write(name, obj):
                (source / name).write_text(json.dumps(obj), encoding="utf8")

            def trial(config):
                name = f"sweep77_{len(list(source.iterdir())):016x}"
                result = dict(namespace=name, run_id=name, config=vars(config), rate=1,
                              p95_ms=2, peak_ram_bytes=3, peak_cores=1, state="equal")
                write(name + ".config.json", dict(config.overrides(), secret="hidden_secret"))
                write(name + ".json", source_run(name))
                write(name + ".result.json", result)
                return result

            write("pilot.json", ["hidden_news_body"])
            write("context.json", {"fixture_hash": "same"})
            write("summary.json", sweep(trial))
            summary = archive(source, output, "1234567")
            self.assertEqual(summary["trial_count"], 11)
            public = gzip.decompress((output / "trials.jsonl.gz").read_bytes())
            self.assertNotIn(b"hidden_", public)
            self.assertNotIn(b"hidden_", (output / "summary.json").read_bytes())
            self.assertEqual(len(public.splitlines()), 11)
            row = json.loads(public.splitlines()[0])
            self.assertEqual(row["raw"]["stream"]["samples"][0]["visible_at"], "T3")
            with self.assertRaises(FileExistsError):
                archive(source, output, "1234567")
