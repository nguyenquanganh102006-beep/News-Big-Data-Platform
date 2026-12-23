"""Offline P2 compatibility check, in its own process. No broker or production outbox."""
from contextlib import redirect_stdout
import hashlib
import json
import shutil
from pathlib import Path
import sys
from unittest.mock import patch

import pyarrow as pa
import pyarrow.fs as fs

sys.path[:0] = [str(Path(__file__).resolve().parents[2] / "src"), str(Path(__file__).parent)]
from a2 import producer
from file_formats import raw_schema
from raw_layout import ParquetLayout, layout
from experiment import core_fingerprint, digest


class Receipt:
    def get(self, timeout):
        return None


class Capture:
    """Use the actual Kafka serializer, writing bounded batches to private files."""
    def __init__(self, directory, serialize, limit):
        self.directory, self.serialize, self.limit = directory, serialize, limit
        self.buffer = []
        self.sha = hashlib.sha256()
        self.blocks = 0

    def send(self, topic, value):
        if topic != "offline":
            raise ValueError("Unexpected topic")
        payload = self.serialize(value)
        self.sha.update(payload + b"\n")
        date = json.loads(payload)["article"].get("pub_date")
        self.buffer.append({"pub_date": date if isinstance(date, str) else None,
                            "envelope": payload.decode("utf-8")})
        if len(self.buffer) >= self.limit:
            self.persist()
        return Receipt()

    def persist(self):
        if not self.buffer:
            return
        table = pa.Table.from_pylist(self.buffer, schema=raw_schema(["pub_date", "envelope"]))
        self.store(self.blocks).write(table, layout(table, 2048))
        self.blocks += 1
        self.buffer.clear()

    def store(self, index):
        return ParquetLayout(fs.LocalFileSystem(), (self.directory / f"block-{index}").as_posix())

    def flush(self, timeout):
        # Receipts only acknowledge in-memory capture. No durable Kafka ACK is simulated.
        pass

    def close(self, timeout):
        self.persist()

    def replay(self):
        for index in range(self.blocks):
            table, _ = self.store(index).read(verify_bytes=True)
            for payload in table["envelope"]:
                yield payload.as_py().encode("utf-8")


def audit(directory, limit=10000):
    directory = Path(directory).resolve()
    pointer = Path(__file__).resolve().parents[2] / "data_artifacts/dashboard_current.json"
    pointer_before = digest(pointer) if pointer.exists() else None
    core = core_fingerprint()
    directory.parent.mkdir(parents=True, exist_ok=True)
    if shutil.disk_usage(directory.parent).free < 8 * 1024**3:
        raise RuntimeError("Insufficient free disk space")
    directory.mkdir(exist_ok=False)
    outbox = directory / "offline.json"
    settings = {"topic": "offline", "outbox": outbox}
    with patch.object(producer, "KafkaProducer", side_effect=lambda **kwargs: kwargs["value_serializer"]):
        capture = Capture(directory, producer.producer(), limit)
        with patch.object(producer, "producer", return_value=capture), patch.object(
                producer, "_FINGERPRINT_CACHE", {}), (directory / "capture.log").open("x", encoding="utf8") as log, redirect_stdout(log):
            first = producer.publish_bronze(settings)
            if not first["messages"]:
                raise ValueError("No legacy messages")
            repeat = producer.publish_bronze(settings)
    state = json.loads(outbox.read_bytes())
    if repeat != dict(snapshots=0, messages=0, skipped_snapshots=len(state)) or len(state) != first["snapshots"]:
        raise ValueError("Snapshot set changed or resume repeated a snapshot")
    items = capture.replay()
    sha = hashlib.sha256()
    stable = hashlib.sha256()
    count = 0
    def order(identity):
        source, name = identity.split("/")
        return not name.startswith("history_"), name, source

    for identity in sorted(state, key=order):
        metadata = state[identity]
        for index in range(metadata["rows"]):
            payload = next(items, None)
            if payload is None:
                raise ValueError("Missing legacy message")
            row = json.loads(payload)
            if (row["bronze_reference"] != f"{identity}:{index}" or row["bronze_sha256"] != metadata["sha256"]
                    or row["article"]["source"] != identity.split("/")[0] or row["schema_version"] != 1):
                raise ValueError("Invalid provenance or order")
            sha.update(payload + b"\n")
            del row["sent_at"]
            stable.update(json.dumps(row, sort_keys=True, ensure_ascii=False).encode("utf8") + b"\n")
            count += 1
    if next(items, None) is not None or count != first["messages"] or sha.digest() != capture.sha.digest():
        raise ValueError("Legacy replay differs from producer")
    if core != core_fingerprint() or pointer_before != (digest(pointer) if pointer.exists() else None):
        raise RuntimeError("Source or dashboard pointer changed during audit")
    result = dict(status="passed", transport="offline", blocks=capture.blocks, snapshots=len(state),
                  core_sha256=core, production_pointer_unchanged=True, pointer_sha256=pointer_before,
                  logical_sha256=stable.hexdigest(), script_sha256=digest(Path(__file__)),
                  messages=count, sources=len({key.split("/")[0] for key in state}),
                  history_snapshots=sum(not order(key)[0] for key in state),
                  skipped_on_resume=repeat["skipped_snapshots"], wire_sha256=sha.hexdigest())
    (directory / "legacy.json").write_text(json.dumps(result, indent=2), encoding="utf8")
    return result


if __name__ == "__main__":
    print(json.dumps(audit(sys.argv[1])))
