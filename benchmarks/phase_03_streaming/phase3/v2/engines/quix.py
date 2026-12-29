"""Quix 3.23 stateful article preparation, with a durable IPC sink per partition."""
from hashlib import sha256
import json
import multiprocessing
from multiprocessing.connection import wait
from pathlib import Path
from time import time


def _worker(topic, group, checkpoint, config, channel):
    from quixstreams import Application
    from quixstreams.models import TopicConfig
    from quixstreams.sinks import BatchingSink
    from phase3.v2.features import prepare

    class Session(Application):
        def _on_assign(self, consumer, partitions):
            super()._on_assign(consumer, partitions)
            channel.send(("assigned", [p.partition for p in partitions if p.topic == topic]))

        def _on_revoke(self, consumer, partitions):
            channel.send(("assigned", []))
            super()._on_revoke(consumer, partitions)

    class DurableInbox(BatchingSink):
        def write(self, batch):
            # Quix flushes before committing a checkpoint. Never acknowledge a
            # partition if the parent's persistent inbox rejected any record.
            channel.send(("batch", [item.value for item in batch]))
            if channel.recv() != "durable":
                raise RuntimeError("Inbox did not acknowledge the partition batch")

    def transform(raw, state):
        # State is scoped to the Kafka article key. Invalidate on ANY payload
        # change. Equivalent content at another URL is still checked globally.
        start = time()
        obj = json.loads(raw)
        article = obj.pop("payload")
        signature = sha256(json.dumps([obj["article_id"], article], sort_keys=True,
                                      separators=(",", ":")).encode()).hexdigest()
        cached = state.get("features")
        if cached and cached["signature"] == signature:
            # Restore only deterministic derived fields. Never reuse timing,
            # send metadata, offsets, sequence numbers or a previous run ID.
            obj.update(cached["fields"])
            obj.update(start=start, preprocess=(time()-start)*1000, feature=0., quix_cache_hit=True)
            return json.dumps(obj).encode()
        result = json.loads(prepare(raw))
        fields = {k: result[k] for k in ("row", "blocking") if k in result}
        state.set("features", {"signature": signature, "fields": fields})
        result.update(start=start, preprocess=result["preprocess"]+(result["start"]-start)*1000,
                      quix_cache_hit=False)
        return json.dumps(result).encode()

    app = Session(
        broker_address="kafka:9092", consumer_group=group, auto_offset_reset="earliest",
        consumer_extra_config={"session.timeout.ms": 10000, "heartbeat.interval.ms": 3000,
                               "max.poll.interval.ms": 600000},
        processing_guarantee="at-least-once", state_dir=checkpoint, use_changelog_topics=True,
        auto_create_topics=True, consumer_poll_timeout=float(config["poll"]),
        commit_interval=float(config["poll"]), commit_every=int(config["batch"]), loglevel="WARNING",
    )
    stream = app.topic(topic, key_deserializer="bytes", value_deserializer="bytes",
                       config=TopicConfig(num_partitions=int(config["partitions"]), replication_factor=1))
    app.dataframe(stream).apply(transform, stateful=True).sink(DurableInbox())
    app.run()


def run(topic, group, checkpoint, config, submit, ready):
    """Run one Quix application per process. Each has one bounded in-flight IPC batch."""
    workers, partitions = int(config["workers"]), int(config["partitions"])
    if not 1 <= workers <= partitions or int(config["batch"]) < 1 or float(config["poll"]) <= 0:
        raise ValueError("Require 1 <= workers <= partitions, positive batch and poll")
    ctx = multiprocessing.get_context("spawn")
    consumers, ownership = {}, {}
    announced = False
    try:
        for slot in range(workers):
            parent, child = ctx.Pipe()
            path = Path(checkpoint) / f"quix-{slot}"
            process = ctx.Process(target=_worker, args=(topic, group, str(path), config, child))
            process.start()
            child.close()
            consumers[parent] = process
            ownership[parent] = []
        while True:
            for channel in wait(list(consumers)):
                try:
                    action, data = channel.recv()
                except EOFError as exc:
                    raise RuntimeError(f"Quix worker {consumers[channel].pid} exited") from exc
                if action == "assigned":
                    ownership[channel] = data
                    assigned = sorted(p for part in ownership.values() for p in part)
                    if not announced and all(ownership.values()) and assigned == list(range(partitions)):
                        announced = True
                        ready()
                elif action == "batch":
                    submit(data)
                    channel.send("durable")
                else:
                    raise RuntimeError(action)
    finally:
        for channel, process in consumers.items():
            channel.close()
            if process.is_alive():
                process.terminate()
        for process in consumers.values():
            process.join(timeout=3)
            if process.is_alive():
                process.kill()
                process.join()
