import gzip
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from phase7.profile_load_report import export


class ReportTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.output = self.root / "out"

    def make(self, mode, key="same"):
        root = self.root / mode
        path = root / mode
        path.mkdir(parents=True)
        context = dict(commit="test", image="img", jar_sha256="jar", cutoff="utc", seed_real=32,
                       base_sha256="base", fresh_sha256="new", fresh_real=128, controlled_per_partition=2,
                       config=dict(PHASE77_BATCH_SIZE="16", PHASE77_FLUSH_MS="250", PHASE77_WORKERS="2",
                                   PHASE7_STREAM_PARALLELISM="4", password="private"))
        (root / "context.json").write_text(json.dumps(context))
        paired = mode != "control"
        stats = dict(max=1, p95=1)
        summary = dict(mode=mode, run_id=mode, initial_sha256=key, rate=2 if paired else 4,
                       latency_ms=stats, freshness_ms=stats, checkpoint=1, stream_commit_retry_log_count=0,
                       layout=dict(replication=2, orc_files={}), membership_check=dict(equal=True, affected_event_count=1),
                       oracle=dict(revision=164+paired, outbox_replay="verified", counts={}))
        if paired:
            summary["overlap"] = dict(started="1", finished="5", commits=2, stream_commits_per_second=1,
                                      batch_retries=0, batch_delta_sha256="b", stream_delta_sha256="s",
                                      gold_to_analytics_ms=stats, batch_membership=["private"], stream_membership=["private"],
                                      batch=dict(started="1", finished="5", attempts=1, conflicts=0, seconds=4, revision=78))
        if mode == "B5-1":
            summary["dashboard"] = dict(clients=1, seconds=4, completed=1, qps=.25, errors=0, error_rate=0,
                                        latency_ms=stats, gap=stats, stale_reads=0, stale_rate=0, queries={})
            query = dict(client=0, query="Q1", head_before=40, start="2", end="4", ms=1, revision=40, gap=0, payload="private")
            (path / "queries.jsonl").write_text(json.dumps(query) + "\n" + json.dumps(dict(query, end="6")))
        (path / "summary.json").write_text(json.dumps(summary))
        stream = dict(analytics_visible=130, committed=130,
                      commits={i: dict(article_key="private", revision=i, committed_at="time") for i in range(130)},
                      first_observed_analytics={i: "stamp" for i in range(130)})
        raw = dict(run_id=mode, status="passed", profile="C" if paired else "B", stream=stream, started_at="1",
                   finished_at="6", fixture_sha256="new", fixture_rows=130, before_revision=34,
                   resources=dict(cpu_cores=stats, memory_bytes=stats, backlog_messages=stats),
                   submission=dict(started="1", published="2", messages="private"), containers_and_queue=[])
        (path / "raw.json").write_text(json.dumps(raw))
        return root

    def test_partial_export_and_redaction(self):
        roots = [self.make(m) for m in ("control", "B3", "B5-1")]
        report = export(roots, self.output, partial=True)
        self.assertEqual(report["throughput_drop_pct"], 50)
        self.assertEqual(report["missing"], ["B5-4", "B5-8"])
        self.assertNotIn("private", json.dumps(report))
        data = gzip.decompress((self.output / "B5-1.json.gz").read_bytes())
        self.assertNotIn(b"private", data)
        self.assertEqual(len(json.loads(data)["queries"]), 1)

    def test_failed_docker_sample_retains_queue_and_redacts_error(self):
        root = self.make("control")
        path = root / "control" / "raw.json"
        raw = json.loads(path.read_bytes())
        raw["containers_and_queue"] = [dict(sampled_at="1", containers_error="private",
                                             queue=dict(ready=2, unacked=64))]
        path.write_text(json.dumps(raw))
        report = export([root], self.output, partial=True)
        self.assertEqual(report["runs"]["control"]["missing_container_samples"], 1)
        data = gzip.decompress((self.output / "control.json.gz").read_bytes())
        self.assertNotIn(b"private", data)
        row, = json.loads(data)["stats"]
        self.assertIsNone(row["containers"])
        self.assertEqual(row["queue"]["ready"], 2)

    def test_no_silent_incomplete_or_duplicate_trials(self):
        root = self.make("control")
        with self.assertRaisesRegex(ValueError, "Missing"):
            export([root], self.output)
        with self.assertRaisesRegex(ValueError, "Multiple"):
            export([root, root], self.output, partial=True)
        (root / "control" / "failure.json").write_text("{}")
        with self.assertRaisesRegex(ValueError, "Invalid"):
            export([root], self.output, partial=True)

    def test_mismatched_seed(self):
        with self.assertRaisesRegex(ValueError, "initial states"):
            export([self.make("control"), self.make("B3", "different")], self.output, partial=True)
