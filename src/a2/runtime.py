"""Single-owner A2 service: Bronze outbox, real Kafka, shared streaming and batch."""
import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import signal
import time

from kafka import KafkaConsumer, TopicPartition


from config import RSS_SOURCES
from crawlers.rss_crawler import crawl_rss_sources
from events.locking import writer_lock
from .config import current, HOME, BOOTSTRAP, atomic_json, BATCH_SECONDS, CRAWL_SECONDS, SCAN_SECONDS
from .producer import ensure_topic, publish_bronze
from .state import State
from .processing import review_annotations, version
from .windows import stream_changes, batch_changes
from .serving import publish_live, reset_overlay, store_counts
from .metrics import Metrics, operation, stage, observe
from batch.repository import CanonicalRepository

STOP = HOME / "stop.request"
STATUS = HOME / "live_status.json"


def crawl_once():
    results, errors = {}, {}
    def fetch_source(source):
        for attempt in range(3):
            try:
                return crawl_rss_sources([source])
            except Exception:
                if attempt == 2:
                    raise
                time.sleep(attempt + 1)
    with ThreadPoolExecutor(max_workers=3) as pool:
        futures = {pool.submit(fetch_source, source): source for source in RSS_SOURCES}
        for future in as_completed(futures):
            source = futures[future]
            try:
                results.update(future.result())
            except Exception as error:
                errors[source] = str(error)
    return {"sources": results, "errors": errors, "records": sum(row["records"] for row in results.values()),
            "configured_sources": len(RSS_SOURCES), "completed_at": datetime.now(timezone.utc).isoformat()}


class Runtime:
    def __init__(self, settings, batch_seconds=BATCH_SECONDS, enrich=True):
        self.settings, self.batch_seconds, self.enrich = settings, batch_seconds, enrich
        if settings.get("layout") != 2:
            raise RuntimeError("Legacy A2 generation preserved. Start a new one with --rebuild --history")
        self.version = version()
        stamp = Path(settings["silver"]) / "processing_version.json"
        if stamp.exists() and json.loads(stamp.read_text())["version"] != self.version:
            raise RuntimeError("Processing version changed. Use --rebuild --history")
        atomic_json(stamp, {"version": self.version})
        ensure_topic(settings["topic"])
        self.state = State(settings["state"])
        self.consumer = KafkaConsumer(bootstrap_servers=BOOTSTRAP, group_id=settings["group"],
                                      api_version_auto_timeout_ms=15000,
                                      enable_auto_commit=False, auto_offset_reset="none", max_poll_records=512,
                                      max_poll_interval_ms=1800000, max_partition_fetch_bytes=8388608,
                                      request_timeout_ms=40000, session_timeout_ms=30000)
        self.tp = TopicPartition(settings["topic"], 0)
        self.consumer.assign([self.tp])
        self.last_ack = self.consumer.committed(self.tp) or 0
        self.consumer.seek(self.tp, self.last_ack)
        # One-time upgrade of the first journal format: re-read retained Bronze
        # envelopes to reconcile capture ordering and populate offset fingerprints.
        if self.state.db.execute("SELECT count(*) FROM kafka_messages WHERE message_fingerprint IS NULL").fetchone()[0]:
            self.consumer.seek(self.tp, 0)
            self.last_ack = 0
        self.annotations = review_annotations()
        self.last_batch = time.monotonic()
        self.home = Path(settings["artifacts"]) / "a2" if "artifacts" in settings else HOME
        self.metrics = Metrics(self.home / settings["run_id"] / "metrics.json")
        previous = self.home / settings["run_id"] / "materialization.json"
        self.stats = json.loads(previous.read_text(encoding="utf-8")) if previous.exists() else {}
        self.heartbeat("starting")

    def heartbeat(self, phase, **extra):
        value = {"architecture": "A2", "pid": os.getpid(), "run_id": self.settings["run_id"],
                 "phase": phase, "heartbeat_at": datetime.now(timezone.utc).isoformat(),
                 "topic": self.settings["topic"], "revision": self.state.meta("revision"),
                 "stream_revision": self.state.meta("stream_revision"), "batch_revision": self.state.meta("batch_revision"),
                 "counts": self.state.counts(), **extra}
        atomic_json(self.home / "live_status.json" if "artifacts" in self.settings else STATUS, value)
        return value

    @operation
    def outbox(self):
        self.heartbeat("publishing_bronze")
        result = publish_bronze(self.settings)
        path = Path(self.settings["outbox"])
        inventory = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}
        self.stats["bronze_inventory"] = {"records": sum(row["rows"] for row in inventory.values()),
                                         "snapshots": len(inventory), "sources": len({source for key, row in inventory.items()
                                            for source in row.get("sources", [row.get("source", key.split("/")[0])])})}
        return result

    def publish_pending(self, serving, revision):
        if self.state.meta("published_revision") == revision:
            return None
        self.heartbeat("publishing_dashboard")
        with stage("publication"):
            atomic_json(getattr(self, "home", HOME) / self.settings["run_id"] / "materialization.json", self.stats)
            metadata = publish_live(self, serving)
            self.state.mark("published_revision", revision)
        return metadata

    def materialize(self, force_batch=False, *, stream_only=False):
        state = self.state
        revision = state.meta("revision")
        if not revision:
            return None
        if not hasattr(self, "version"):
            self.version = version()
        serving = Path(self.settings["canonical"]).with_name("merged.duckdb")
        if state.meta("stream_revision") != revision:
            state.mark("published_revision", -1)
            stream_changes(self, serving)
            state.mark("stream_revision", revision)
        metadata = None
        if not state.meta("reset_overlay"):
            metadata = self.publish_pending(serving, revision)
        if hasattr(self, "metrics"):
            self.metrics.published()
        if stream_only and not state.meta("reset_overlay"):
            return metadata
        due = force_batch or time.monotonic() - self.last_batch >= self.batch_seconds
        if not state.meta("reset_overlay") and (not due or state.meta("batch_revision") == revision):
            return metadata
        self.last_batch = time.monotonic()
        ready = state.db.execute("SELECT 1 FROM processing_state WHERE batch_dirty AND published_at<=now() LIMIT 1").fetchone()
        if not ready and not state.meta("reset_overlay"):
            return metadata
        start = time.perf_counter()
        wall_start = time.time() * 1000
        before = store_counts(serving, CanonicalRepository)
        state.mark("published_revision", -1)
        state.mark("reset_overlay", 1)
        if ready:
            batch_changes(self)
        with stage("serving"):
            pending = reset_overlay(self, serving)
        if not pending:
            state.mark("batch_revision", revision)
        state.mark("reset_overlay", 0)
        metadata = self.publish_pending(serving, revision)
        seconds = time.perf_counter() - start
        if hasattr(self, "metrics"):
            self.metrics.batch_span = (wall_start, time.time() * 1000)
        observe(batch_seconds=round(seconds, 6), stream_blocked_ms=round(1000*seconds, 2),
                before_batch=before, after_batch=metadata["pipeline_counts"]["gold"])
        self.last_batch = time.monotonic()
        return metadata

    def receive(self, timeout):
        with stage("kafka_consumer"):
            messages = self.consumer.poll(timeout_ms=timeout, max_records=512)
        records = [record for group in messages.values() for record in group]
        if not records:
            return None
        with stage("normalization", len(records)):
            stats = self.state.ingest(records)
        if hasattr(self, "metrics"):
            self.metrics.rows["kafka_consumer"] += len(records)
            self.metrics.received(records, stats)
        return stats

    def acknowledge(self):
        with stage("kafka_consumer"):
            self.consumer.commit()
            self.last_ack = self.consumer.position(self.tp)

    def report_lag(self):
        lag = max(0, self.consumer.end_offsets([self.tp])[self.tp] - self.last_ack)
        if hasattr(self, "metrics"):
            self.metrics.save(lag)
        return lag

    @operation
    def drain(self, force_batch=True):
        target = self.consumer.end_offsets([self.tp])[self.tp]
        totals = {"received": 0, "inserted": 0, "updated": 0, "unchanged": 0, "replayed": 0, "quarantined": 0}
        while self.consumer.position(self.tp) < target:
            stats = self.receive(1000)
            if not stats:
                continue
            for key, count in stats.items():
                totals[key] += count
            self.heartbeat("consuming", kafka_target=target, kafka_position=self.consumer.position(self.tp), batch=stats)
            print(f"[A2 Consume] {self.consumer.position(self.tp)}/{target} {stats}", flush=True)
        metadata = self.materialize(force_batch)
        # All journal + Silver + provisional projection commits have succeeded.
        # A crash before this point replays Kafka records; the offset ledger is idempotent.
        self.acknowledge()
        self.heartbeat("ready", kafka_target=target, kafka_committed=self.last_ack, lag=self.report_lag())
        return {"consumed": totals, "counts": self.state.counts(), "kafka_target": target,
                "kafka_committed": self.last_ack, "dashboard": metadata}

    @operation
    def live_tick(self):
        # Never accept another version before repairing an interrupted partition move.
        if self.state.meta("published_revision") < 0 and self.state.meta("revision"):
            self.materialize(stream_only=True)
        stats = self.receive(1000)
        if stats:
            self.materialize(stream_only=True)
            self.acknowledge()
        result = self.materialize(False)
        if stats or result:
            lag = self.report_lag()
        else:
            lag = max(0, self.consumer.highwater(self.tp) or 0) - self.last_ack
        self.heartbeat("running", kafka_committed=self.last_ack, lag=max(0, lag))

    def close(self):
        self.heartbeat("stopped")
        self.consumer.close()
        self.state.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rebuild", action="store_true", help="New Kafka namespace and derived generation; original Bronze stays intact")
    parser.add_argument("--history", action="store_true", help="Replay all Bronze snapshots (never Silver) before watching live")
    parser.add_argument("--crawl-once", action="store_true")
    parser.add_argument("--once", action="store_true", help="Drain/publish and exit instead of running the continuous service")
    parser.add_argument("--stop", action="store_true", help="Request graceful shutdown of the current A2 service")
    parser.add_argument("--crawl-seconds", type=int, default=CRAWL_SECONDS)
    parser.add_argument("--scan-seconds", type=int, default=SCAN_SECONDS)
    parser.add_argument("--batch-seconds", type=int, default=BATCH_SECONDS)
    parser.add_argument("--no-network-enrichment", action="store_true")
    args = parser.parse_args()
    if min(args.crawl_seconds, args.scan_seconds, args.batch_seconds) < 1:
        parser.error("schedule intervals must be positive")
    HOME.mkdir(parents=True, exist_ok=True)
    if args.stop:
        STOP.write_text(datetime.now(timezone.utc).isoformat(), encoding="utf-8")
        print("A2 graceful stop requested; the active transaction/projection will finish first.")
        return
    with writer_lock(HOME / "runtime"):
        STOP.unlink(missing_ok=True)
        settings = current(args.rebuild)
        settings["history"] = args.history or args.rebuild
        runtime = Runtime(settings, args.batch_seconds, not args.no_network_enrichment)
        stopping = False
        def stop(*_):
            nonlocal stopping
            stopping = True
        for sig in (signal.SIGTERM, signal.SIGINT):
            signal.signal(sig, stop)
        progress = {"run_id": settings["run_id"], "settings": settings, "started_at": datetime.now(timezone.utc).isoformat()}
        try:
            if runtime.state.meta("published_revision") == -1 and runtime.state.meta("revision") > 0:
                runtime.materialize(False)
            progress["history_producer"] = runtime.outbox()
            progress["history"] = runtime.drain(args.once or settings["history"])
            atomic_json(HOME / "last_run.json", progress)
            if args.crawl_once:
                runtime.heartbeat("crawling_new")
                progress["new_crawl"] = crawl_once()
                atomic_json(HOME / "last_crawl.json", progress["new_crawl"])
                progress["new_producer"] = runtime.outbox()
                progress["new_data"] = runtime.drain(True)
                atomic_json(HOME / "last_run.json", progress)
            if args.once:
                progress["completed_at"] = datetime.now(timezone.utc).isoformat()
                atomic_json(HOME / "last_run.json", progress)
                print(json.dumps(progress, ensure_ascii=False, default=str), flush=True)
                return
            last_scan = last_crawl = time.monotonic()
            # Slow RSS sites must not block Kafka consumption or the batch clock.
            with ThreadPoolExecutor(max_workers=1) as crawl_pool:
                crawl_job = None
                while not stopping and not STOP.exists():
                    try:
                        now = time.monotonic()
                        if now - last_crawl >= args.crawl_seconds and crawl_job is None:
                            crawl_job = crawl_pool.submit(crawl_once)
                        if crawl_job is not None and crawl_job.done():
                            try:
                                atomic_json(HOME / "last_crawl.json", crawl_job.result())
                            except Exception as error:
                                atomic_json(HOME / "last_crawl.json", {"sources": {}, "errors": {"crawler": repr(error)}})
                            finally:
                                crawl_job = None
                                last_crawl = time.monotonic()
                        if now - last_scan >= args.scan_seconds:
                            runtime.outbox()
                            last_scan = time.monotonic()
                        runtime.live_tick()
                    except Exception as error:
                        runtime.heartbeat("retrying", error=repr(error))
                        print(f"[A2 Retry] {error!r}", flush=True)
                        # Restore the last ACK; durable journal/projection flags
                        # permit retry after a crash between DB commit and ACK.
                        runtime.consumer.seek(runtime.tp, runtime.last_ack)
                        time.sleep(5)
        except BaseException as error:
            progress["error"] = repr(error)
            atomic_json(HOME / "last_run.json", progress)
            raise
        finally:
            runtime.close()


if __name__ == "__main__":
    main()
