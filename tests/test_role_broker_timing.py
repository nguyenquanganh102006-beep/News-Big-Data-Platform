from pathlib import Path
from types import SimpleNamespace
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "benchmark/roles"))
from broker_timing import JournalClock, metrics
from broker_series import plan, schedule
from broker_report import paired, resource_window, bulk_phases, bulk_comparison


class JournalTiming(unittest.TestCase):
    def test_bulk_time_accounting(self):
        result = dict(duration_s=10, enqueue_s=2, after_enqueue_s=8, throughput=.2, replay_s=3)
        times = dict(start=100, sent=[100,101], batches=[[1,103],[2,107]])
        phases = bulk_phases(result, times)
        self.assertEqual(phases, dict(enqueue_s=2, journal_drain_s=5, post_journal_s=3, replay_s=3))
        for bad in (dict(enqueue_s=4), dict(after_enqueue_s=9), dict(throughput=.25)):
            with self.assertRaises(ValueError):
                bulk_phases(dict(result, **bad), times)
        inputs = {key: [dict(phases, repetition=i, throughput=i*scale, duration_s=10, drain_s=8)
                        for i in range(1,6)] for key,scale in (("kafka",1),("redis1",.25),("redis512",2))}
        comparison = bulk_comparison(inputs)["throughput"]
        self.assertEqual(comparison["redis_minus_kafka"]["redis512"]["median"], 3)
        inputs["redis1"].reverse()
        with self.assertRaises(ValueError):
            bulk_comparison(inputs)

    def test_cohorts_and_pairs(self):
        jobs = schedule()
        self.assertEqual(len(jobs), 15)
        self.assertEqual(set(jobs), {(i, backend) for i in range(1, 6)
                                    for backend in ("redis1", "redis512", "kafka")})
        for workload in ("regular", "pressure", "bulk10", "bulk50"):
            queued = plan(workload, "earlier")["jobs"]
            self.assertEqual(len({job["name"] for job in queued}), 60)
        self.assertEqual(paired([1, 2, 3, 4, 5])["median"], 3)

    def test_docker_nanoseconds_and_timer_edges(self):
        samples = [[dict(container_id="x", engine_read=f"1970-01-01T00:00:0{i}.000000001Z",
                         cpu_total_ns=i*100000000, memory_working_set_bytes=10*i,
                         networks={"eth0": {"rx_bytes": i, "tx_bytes": i*2}})] for i in range(5)]
        summary = resource_window(samples, "x", {"started_unix": 0.5, "finished_unix": 3.5})
        self.assertEqual(summary["samples"], 3)
        self.assertEqual(summary["tx_bytes"], 4)
        self.assertEqual(summary["peak_working_bytes"], 30)

    def test_commit_after_ingest_only(self):
        calls = []
        def write(records):
            if not records:
                raise RuntimeError("Rollback")
            calls.append("commit")
            return {"received": len(records)}
        observe = JournalClock(write, "trial", lambda: len(calls))
        with self.assertRaises(RuntimeError):
            observe([])
        self.assertEqual(observe.batches, [])
        records = [SimpleNamespace(topic="trial", partition=0, offset=i) for i in range(3)]
        observe(records[:2])
        observe(records[2:])
        self.assertEqual(observe.batches, [(2, 1), (3, 2)])
        with self.assertRaises(ValueError):
            observe(records)

    def test_per_message_percentiles_and_producer_drift(self):
        summary = metrics([1, 2, 4, 5], [(2, 4.5), (4, 6)], 1, 1)
        self.assertEqual(summary["peak_attempted_uncommitted"], 3)
        self.assertEqual(summary["send_to_journal_s"]["p50"], 2)
        self.assertEqual(summary["send_to_journal_s"]["p95"], 3.5)
        self.assertEqual(summary["scheduled_to_journal_s"]["p50"], 2.5)
        self.assertEqual(summary["producer_lateness_s"]["p95"], 1)
        self.assertEqual(summary["tail_after_last_send_s"], 1)

    def test_missing_or_impossible_offsets(self):
        for batches in ([], [(1, 3)], [(2, 1.9)], [(2, 3), (2, 3)], [(1, 4), (2, 3)]):
            with self.assertRaises(ValueError):
                metrics([1, 2], batches, 0)
