"""Quix 3.23 stateful per-key envelope tracking, with a durable IPC sink per partition."""
from hashlib import sha256
import multiprocessing
from multiprocessing.connection import wait
from pathlib import Path


def _worker(topic, group, checkpoint, config, channel):
    from quixstreams import Application, message_context
    from quixstreams.models import TopicConfig
    from quixstreams.sinks import BatchingSink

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
        # Preserve original bytes even on replay. A stale snapshot can add a
        # missing body, so only the A2 journal resolves article versions.
        ctx = message_context()
        digest = sha256(raw).hexdigest()
        last = state.get("last_envelope")
        if last and last["partition"] == ctx.partition and last["offset"] == ctx.offset:
            if last["sha256"] != digest:
                raise RuntimeError("Kafka offset reused with another envelope")
        if not last or last["partition"] != ctx.partition or ctx.offset > last["offset"]:
            state.set("last_envelope", dict(partition=ctx.partition, offset=ctx.offset, sha256=digest))
        return ctx.partition, ctx.offset, raw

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
