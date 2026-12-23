"""W5 through production Runtime with identical synthetic changes on each P4 broker."""
from contextlib import ExitStack
from hashlib import sha256
import json
from pathlib import Path
import re
import sys
from types import SimpleNamespace
from unittest.mock import patch

from experiment import current, digest, core_fingerprint
from a2.config import atomic_json

BACKENDS = ("kafka", "redis1", "redis512")
CASES = ("initial", "same_url_update", "late_article", "retraction_removes_old_gold",
         "stale_capture_ignored", "same_offsets_replayed", "obsolete_version_rebuild")


def validate(proof, core):
    cases = proof["cases"]
    if (proof["status"] != "passed" or proof["source_sha256"] != core
            or proof["processor"] != "polars" or not proof["production_pointer_unchanged"]
            or not proof["business_source_unchanged"] or set(cases) != set(CASES)):
        raise ValueError("Unverified W5 result")
    a, = cases["initial"]["confirmed_keys"]
    b, = cases["retraction_removes_old_gold"]["confirmed_keys"]
    if a == b:
        raise ValueError("Missing distinct late article")
    for i, (case, keys) in enumerate(zip(CASES, [[a],[a],sorted([a,b]),[b],[b],[b],[b]]), 1):
        expected = dict(passed=True, confirmed_keys=keys, revision=min(4,i), committed=min(5,i),
                        events=dict(canonical=1, provisional=1))
        if cases[case] != expected:
            raise ValueError("W5 mismatch at "+case)
    return cases


def worker(exp, token, backend):
    import update_trial
    import a2.runtime as rt
    from redis_watermark import WatermarkConsumer, ListBroker, Producer
    import redis
    if not __debug__ or not re.fullmatch("[0-9a-f]{32}", token) or backend not in BACKENDS:
        raise ValueError("Invalid W5 execution")
    target = exp/"broker_updates"/token
    core = core_fingerprint()
    namespace = "role-p4-"+token
    payloads, consumers, topics, exports = [], [], set(), []
    limit = 1 if backend == "redis1" else 512

    def connect():
        return redis.Redis(host="p4-list", socket_timeout=30, socket_connect_timeout=10)

    def consumer(**kwargs):
        topic, = topics
        client = WatermarkConsumer(connect(), namespace, limit, topic, lambda: iter(payloads))
        consumers.append(client)
        return client

    def producer(value_serializer, **kwargs):
        def serialize(value):
            payloads.append(value_serializer(value))
            return payloads[-1]
        topic, = topics
        return Producer(ListBroker(connect(),namespace,limit), topic, serialize)

    export = update_trial.export_evidence

    def capture(work, destination):
        metadata = export(work, destination)
        exports.append((work, destination, metadata))
        return metadata

    with ExitStack() as stack:
        stack.enter_context(patch.object(update_trial, "export_evidence", capture))
        if backend != "kafka":
            with connect() as client:
                if client.dbsize() or client.config_get("appendonly","appendfsync","maxmemory-policy") != {
                        "appendonly":"yes","appendfsync":"always","maxmemory-policy":"noeviction"}:
                    raise RuntimeError("Redis must start empty with AOF always")
            stack.enter_context(patch.object(rt,"ensure_topic",topics.add))
            stack.enter_context(patch.object(rt,"KafkaConsumer",consumer))
            stack.enter_context(patch.object(update_trial,"KafkaProducer",producer))
        update_trial.run(SimpleNamespace(experiment=str(exp), processor="polars", bootstrap="p4-log:9092"))
    (work, destination, metadata), = exports
    proof = json.loads((destination/"update_validation.json").read_bytes())
    cases = validate(proof,core)
    messages = json.loads((work/"synthetic_messages.json").read_bytes())
    if len(messages) != 5 or proof["id"] != destination.name:
        raise ValueError("Unverified trial")
    if backend != "kafka":
        if (len(consumers) != 2 or [c.deliveries for c in consumers] != [10,0]
                or [c.confirmed for c in consumers] != [5,5] or consumers[0].rebuild_s is None
                or [json.loads(p) for p in payloads] != messages):
            raise ValueError("Redis replay or restart did not match the original delivery")
    articles = json.dumps([m["article"] for m in messages], sort_keys=True).encode()
    atomic_json(target/(backend+".json"), dict(backend=backend, trial_id=proof["id"], cases=cases,
                articles_sha256=sha256(articles).hexdigest(), archive_sha256=metadata["sha256"],
                proof_sha256=digest(destination/"update_validation.json"), core_sha256=core))


if __name__ == "__main__":
    worker(current(sys.argv[1]).resolve(), *sys.argv[2:])
