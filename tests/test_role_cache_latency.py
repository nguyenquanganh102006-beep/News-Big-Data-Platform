from pathlib import Path
import sys
import socket
import json
import tempfile
import unittest
from unittest.mock import patch

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "benchmark/roles"))
import cache_latency
from cache_series import schedule
from cache_summary import load_trial
from experiment import digest
from query_pack import DDL, results


class CacheLatency(unittest.TestCase):
    def setUp(self):
        root = tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.paths = [Path(root.name) / f"{n}.duckdb" for n in range(2)]
        with duckdb.connect(str(self.paths[0])) as db:
            db.execute(DDL)
            db.execute("INSERT INTO events(event_id,country) VALUES('a','VN')")
        cache_latency.next_generation(*self.paths)

    def test_readers(self):
        with duckdb.connect(str(self.paths[1]), read_only=True) as db:
            db.execute("SET TimeZone='UTC'")
            self.assertIn(["__p5_event__", 1, "2026-12-18 00:00:00+00:00",
                           "2026-12-18 00:00:00+00:00"], results(db)["event_evidence"])
        direct, _ = cache_latency.measure(self.paths, "none", 2, 1, 1)
        data = {}
        class Client:
            def __init__(self):
                self.client = self
            def version(self):
                return "7.4.2"
            def close(self):
                pass
            def get(self, name):
                return data.get(name)
            def set(self, name, value, ttl):
                data[name] = value
        with patch.object(cache_latency, "RedisCache", Client):
            cached, _ = cache_latency.measure(self.paths, "redis", 2, 1, 1)
        self.assertEqual(direct["answers_sha256"], cached["answers_sha256"])
        self.assertEqual(cached["packs"], 10)
        self.assertEqual(cached["metrics"]["warm_after"]["outcomes"], {"hit": 16})
        self.assertEqual(cached["metrics"]["forced_miss"]["outcomes"], {"miss": 16})

    def test_reject_wrong_generation(self):
        def stale(client, ns, generation, identity, compute, ttl):
            return [], "hit"
        with patch.object(cache_latency, "cached", stale), patch.object(cache_latency, "RedisCache") as client:
            client.return_value.version.return_value = "7.4.2"
            with self.assertRaisesRegex(ValueError, "Stale"):
                cache_latency.measure(self.paths, "redis", 1, 1, 1)


class CacheControls(unittest.TestCase):
    def test_evidence_rejects_changed_measurements(self):
        job = dict(backend="none", clients=1, repetition=1)
        phases = [("cold", 0, 1), ("warm_before", 0, 25), ("invalidate", 1, 1),
                  ("warm_after", 1, 25), ("forced_miss", 1, 10)]
        rows = [dict(reader=0, phase=phase, ms=dict.fromkeys(cache_latency.QUERIES, 1.0),
                     pack_ms=10, start=i, end=i+0.01, outcomes=["direct"] * 8)
                for phase, _, count in phases for i in range(count)]
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp)
            folder = home / "trial-00"
            folder.mkdir()
            samples = folder / "samples.json"
            samples.write_text(json.dumps(rows))
            common = dict(core_sha256="a", source_database_sha256="b", answers_sha256="c")
            trial = dict(**job, **common, status="passed", script_sha256="d", packs=62,
                         query_order=list(cache_latency.QUERIES), generation_sha256=["1", "2"],
                         samples_sha256=digest(samples), metrics=cache_latency.summarize(rows, 1, phases, "none"))
            path = folder / "trial.json"
            path.write_text(json.dumps(trial))
            entry = dict(**job, path="trial-00/trial.json", sha256=digest(path))
            series = dict(**common, completed=[entry], harness_sha256={"cache_latency.py": "d"})
            self.assertEqual(load_trial(home, series, 0, job), trial)
            trial["metrics"]["cold"]["pack_ms"]["p95"] = 0
            path.write_text(json.dumps(trial))
            entry["sha256"] = digest(path)
            with self.assertRaises(ValueError):
                load_trial(home, series, 0, job)

    def test_randomized_complete_series(self):
        jobs = schedule()
        self.assertEqual(jobs, schedule())
        self.assertEqual(len(jobs), 45)
        self.assertEqual({(j["backend"], j["clients"], j["repetition"]) for j in jobs},
                         {(b, c, r) for b in ("none", "redis", "memcached")
                          for c in (1, 5, 10) for r in range(1, 6)})

    def test_memcached_reuses_socket(self):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server:
            server.bind(("127.0.0.1", 0))
            server.listen(1)
            with socket.create_connection(server.getsockname(), timeout=2) as sock:
                peer, _ = server.accept()
                with peer, patch.object(cache_latency.Memcached, "_connect", return_value=sock) as connect:
                    client = cache_latency.PersistentMemcached()
                    peer.sendall(b"VERSION 1.6.33\r\n")
                    self.assertEqual(client.version(), "1.6.33")
                    peer.sendall(b"END\r\n")
                    self.assertIsNone(client.get("role:p5:test"))
                    peer.sendall(b"STORED\r\n")
                    client.set("role:p5:test", b"OK")
                    peer.sendall(b"VALUE role:p5:test 0 2\r\nOK\r\nEND\r\n")
                    self.assertEqual(client.get("role:p5:test"), b"OK")
                    connect.assert_called_once()
