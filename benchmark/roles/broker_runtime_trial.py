"""P4 W1/W2 with identical A2 Runtime, Polars, input bytes and private publication."""
import argparse
from contextlib import ExitStack
from hashlib import sha256
import json
from pathlib import Path
import sys
import threading
import time
from unittest.mock import patch
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "src"), str(Path(__file__).parent)]
import polars as pl
from kafka import KafkaProducer
from a2.config import atomic_json
from artifact_io import export_evidence
from auxiliary import activate_frozen
from baseline import Resources, validate_outputs
from broker_timing import JournalClock, metrics
from experiment import current, digest, core_fingerprint, freeze_harness
from processor_backfill_trial import cpu_usage
from redis_watermark import Producer, WatermarkConsumer, ListBroker, serialize


def messages(raw, meta):
    for row in raw.iter_rows(named=True):
        yield serialize(dict(article=row, bronze_reference="frozen-catalog-raw-fields/" + meta["id"],
                             bronze_sha256=meta["raw_sha256"], input_kind="catalog_raw_replay", schema_version=1))


def run(args):
    exp = current(args.experiment).resolve()
    core = core_fingerprint()
    assert core == json.loads((exp / "checkpoints.json").read_bytes())["core_sha256"]
    activate_frozen(exp)
    from a2 import runtime as rt, publish as pub, producer as outbox
    if args.series:
        rt.BOOTSTRAP = outbox.BOOTSTRAP = "p4-log:9092"
    folder = exp / "datasets" / args.dataset
    assert folder.resolve().parent == (exp / "datasets").resolve()
    meta = json.loads((folder / "manifest.json").read_bytes())
    assert meta["id"] == args.dataset and digest(folder / "raw.parquet") == meta["raw_sha256"]
    raw = pl.read_parquet(folder / "raw.parquet")
    keys = pl.read_parquet(folder / "reference.parquet", columns=["article_key"])["article_key"].to_list()
    assert raw.height == len(keys) == len(set(keys)) > 0
    topic = "role-p4-" + uuid4().hex
    name = "P4-" + args.backend + "-" + args.mode + "-" + topic[-12:]
    work = Path("/work") / exp.name / name
    work.mkdir(parents=True)
    target = exp / "runs" / name
    pointer = ROOT / "data_artifacts/dashboard_current.json"
    before = digest(pointer)
    rt.HOME = work / "runtime"
    rt.HOME.mkdir()
    rt.STATUS, rt.STOP = rt.HOME / "live_status.json", rt.HOME / "stop.request"
    pub.DATA_ARTIFACTS_DIR = work / "ui"
    settings = dict(run_id=name, topic=topic, group=topic + "-consumer", state=str(work / "journal.duckdb"),
                    silver=str(work / "silver"), stream=str(work / "provisional.duckdb"),
                    canonical=str(work / "canonical.duckdb"), outbox=str(work / "unused.json"))
    size = 1 if args.backend == "redis1" else 512
    live = args.mode == "live"
    result = dict(trial_id=name, status="running", candidate=args.backend, processor="polars", topic=topic,
                  profile="P4-" + args.mode, purpose="broker", repetition=args.repetition, batch_limit=size,
                  series=args.series,
                  dataset_sha256=meta["raw_sha256"], workload=args.dataset, core_sha256=core,
                  input_rows=raw.height, manual_review_overrides=True, ranking_eligible=False,
                  auxiliary_manifest_sha256=digest(exp / "auxiliary_manifest.json"),
                  harness_sha256=freeze_harness(work), rate=args.rate if live else None,
                  durability="Kafka RF1 acks=all" if args.backend == "kafka" else "Redis AOF always, one node")
    atomic_json(work / "config.json", result)
    resources = Resources()
    ready, sent, published, backlog = {}, [], [], []
    original_publish = rt.publish

    def publish(settings, catalog, *values):
        manifest = original_publish(settings, catalog, *values)
        now = time.perf_counter()
        if live:
            for key in catalog["article_key"]:
                ready.setdefault(key, now)
        published.append(dict(at=now, rows=catalog.height, revision=manifest["revision"],
                              batch_revision=manifest["batch_revision"]))
        return manifest

    try:
        with ExitStack() as stack:
            stack.enter_context(patch.object(rt, "publish", publish))
            start_setup = time.perf_counter()
            if args.backend != "kafka":
                import redis
                def connect():
                    return redis.Redis(host="p4-list" if args.series else "broker-redis",
                                       socket_timeout=30, socket_connect_timeout=10)
                consumer = WatermarkConsumer(connect(), topic, size, topic, lambda: messages(raw, meta))
                config = consumer.client.config_get("appendonly", "appendfsync", "maxmemory-policy")
                assert config == {"appendonly": "yes", "appendfsync": "always", "maxmemory-policy": "noeviction"}
                assert not consumer.client.exists(consumer.ready, consumer.pending, consumer.ack,
                                                  consumer.end, consumer.digests)
                stack.enter_context(patch.object(rt, "ensure_topic", lambda name: None))
                stack.enter_context(patch.object(rt, "KafkaConsumer", lambda **kwargs: consumer))
            runtime = rt.Runtime(settings, batch_seconds=900, enrich=False)
            stack.callback(runtime.close)
            runtime.state.db.execute("SET memory_limit='512MB'")
            journal = JournalClock(runtime.state.ingest, topic)
            runtime.state.ingest = journal
            if args.backend == "kafka":
                producer = KafkaProducer(bootstrap_servers=rt.BOOTSTRAP, acks="all", retries=10,
                                         max_in_flight_requests_per_connection=1, max_request_size=8388608)
            else:
                producer = Producer(ListBroker(connect(), topic, size), topic, lambda payload: payload)
            stack.callback(producer.close, timeout=10)
            assert runtime.consumer.end_offsets([runtime.tp])[runtime.tp] == runtime.last_ack == 0
            result["setup_s"] = time.perf_counter() - start_setup
            errors, done, wire = [], threading.Event(), sha256()

            def enqueue():
                pending = []
                try:
                    for index, payload in enumerate(messages(raw, meta)):
                        deadline = start + index / args.rate if live else start
                        if live:
                            time.sleep(max(0, deadline - time.perf_counter()))
                        wire.update(payload + b"\n")
                        sent.append(time.perf_counter())
                        pending.append((index, producer.send(topic, value=payload)))
                        if len(pending) >= 128:
                            for i, future in pending:
                                assert future.get(timeout=120).offset == i
                            pending.clear()
                    for i, future in pending:
                        assert future.get(timeout=120).offset == i
                    producer.flush(timeout=120)
                    result["enqueue_s"] = time.perf_counter() - start
                except BaseException as exc:
                    errors.append(exc)
                finally:
                    done.set()

            with resources:
                wall, cpu, start = time.time(), cpu_usage(), time.perf_counter()
                if live:
                    thread = threading.Thread(target=enqueue, daemon=True)
                    thread.start()
                    while not done.is_set() or runtime.last_ack < raw.height:
                        if errors:
                            raise errors[0]
                        if time.perf_counter() - start > 3600:
                            raise TimeoutError("Broker trial exceeded one hour")
                        runtime.live_tick()
                        backlog.append(dict(at=time.perf_counter()-start, attempted=len(sent), ack=runtime.last_ack))
                    thread.join()
                    if errors:
                        raise errors[0]
                    runtime.materialize(True)
                else:
                    enqueue()
                    if errors:
                        raise errors[0]
                    runtime.drain(force_batch=True)
                elapsed = time.perf_counter() - start
                result.update(duration_s=elapsed, throughput=raw.height/elapsed, container_cpu_seconds=cpu_usage()-cpu,
                              primary_wall_window=dict(started_unix=wall, finished_unix=time.time()),
                              after_enqueue_s=max(0, elapsed-result["enqueue_s"]), wire_sha256=wire.hexdigest())
            committed = runtime.consumer.committed(runtime.tp)
            assert committed == runtime.last_ack == len(sent) == raw.height
            result["broker_committed"] = committed
            runtime.state.ingest = journal.ingest
            timing = dict(sent=sent, batches=journal.batches, start=start, rate=args.rate if live else None)
            result["journal_metrics"] = metrics(**timing)
            atomic_json(work / "journal_timing.json", timing)
            result["journal_timing_sha256"] = digest(work / "journal_timing.json")
            result["worker_peak_bytes"] = int(Path("/sys/fs/cgroup/memory.peak").read_text())
            if live:
                assert set(ready) == set(keys)
                rows = [dict(article_key=k, scheduled=start+i/args.rate, sent=sent[i], ready=ready[k],
                             latency=ready[k]-sent[i], schedule_latency=ready[k]-start-i/args.rate)
                        for i, k in enumerate(keys)]
                assert all(r["latency"] >= 0 for r in rows)
                atomic_json(work / "message_visibility.json", rows)
                atomic_json(work / "backlog.json", backlog)
            else:
                revision = runtime.state.meta("revision")
                replay_started = time.perf_counter()
                runtime.consumer.seek(runtime.tp, 0)
                replay = runtime.drain(force_batch=True)
                assert replay["consumed"]["replayed"] == committed and runtime.state.meta("revision") == revision
                assert runtime.consumer.committed(runtime.tp) == committed
                result.update(replay_unchanged=True, replay_s=time.perf_counter()-replay_started)
            if args.backend != "kafka":
                assert consumer.deliveries == committed * (1 if live else 2)
                assert consumer.confirmed == committed and not consumer.client.exists(consumer.ready, consumer.pending)
                result.update(max_unacked=consumer.max_unacked, polls=consumer.polls, commits=consumer.commits,
                              producer_retries=producer.retries,
                              redis_rebuild_s=consumer.rebuild_s)
            catalog = pl.read_parquet(work / "silver/catalog.parquet")
            result["correctness"] = validate_outputs(catalog, keys, work / "canonical.duckdb", work / "provisional.duckdb")
            atomic_json(work / "publications.json", published)
        result["status"] = "passed"
    except BaseException as exc:
        result.update(status="failed", error=repr(exc))
        raise
    finally:
        result.update(business_source_unchanged=core_fingerprint() == core,
                      production_pointer_unchanged=digest(pointer) == before)
        if not result["business_source_unchanged"] or not result["production_pointer_unchanged"]:
            result["status"] = "invalid"
        atomic_json(work / "resources.json", resources.rows)
        atomic_json(work / "result.json", result)
        if args.series and live and result["status"] == "passed":
            from broker_archive import export_live
            export_live(work, target)
        else:
            export_evidence(work, target)
    assert result["status"] == "passed"
    print(name, flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--experiment", required=True)
    parser.add_argument("--series", action="store_true", help="Dedicated resource-matched P4 services")
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--mode", choices=["live", "bulk"], required=True)
    parser.add_argument("--backend", choices=["kafka", "redis1", "redis512"], required=True)
    parser.add_argument("--rate", type=float, default=5)
    parser.add_argument("--repetition", type=int, default=0)
    args = parser.parse_args()
    if args.rate <= 0:
        parser.error("Positive rate required")
    run(args)
