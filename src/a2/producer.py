"""Bronze is the durable filesystem outbox; Kafka acknowledgements checkpoint it."""
import hashlib
import json
from io import BytesIO
from pathlib import Path
from datetime import datetime, timezone

import duckdb
import polars as pl
from config.main import DATA_BRONZE_DIR
from streaming.message import normalize_article
from streaming.pipeline import clean_article
from .state import observed_at, signature
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from .metrics import stage, measured
from .config import BOOTSTRAP, atomic_json
from preprocessors.run import bronze_snapshots

_FINGERPRINT_CACHE = {}


def ensure_topic(topic):
    admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP, api_version_auto_timeout_ms=15000)
    try:
        try:
            admin.create_topics([NewTopic(topic, 1, 1)])
        except TopicAlreadyExistsError:
            pass
    finally:
        admin.close()


def producer():
    return KafkaProducer(bootstrap_servers=BOOTSTRAP, acks="all", retries=10,
                         api_version_auto_timeout_ms=15000,
                         max_in_flight_requests_per_connection=1, max_request_size=8388608,
                         value_serializer=lambda value: json.dumps(value, ensure_ascii=False, default=str, allow_nan=False).encode("utf-8"))


def additional_snapshots(settings):
    root = Path(settings.get("bronze", DATA_BRONZE_DIR))
    if settings.get("history"):
        for pattern in ("history_????/*/*.parquet", "english/expanded/*/*/bodies.parquet"):
            for file in root.glob(pattern):
                yield file.parent.name, file
    if settings.get("layout") == 2 or settings.get("history"):
        for file in root.glob("english/rss/*/*.parquet"):
            yield file.stem, file


def changed_version(db, raw, envelope):
    """Compare cleaned fields, retaining previously sent bodies for RSS-only updates."""
    try:
        item = clean_article(normalize_article(dict(raw, description=raw.get("description") or "",
                                                   content=raw.get("content") or "")))
        captured = observed_at(raw, envelope)
    except (ValueError, TypeError, KeyError):
        return True  # the consumer records the original malformed input in quarantine
    key = item["article_key"]
    body = hashlib.sha256(item["content"].encode()).hexdigest() if item.get("content") else None
    header = signature(dict(item, content="", link=item["normalized_url"]))
    old = db.execute("SELECT header,body,captured FROM sent WHERE article_key=?", [key]).fetchone()
    if old:
        if captured and old[2] and captured < old[2]:
            if old[1] or not body:
                return False
            header, captured = old[0], old[2]
        body = body or old[1]
    db.execute("INSERT OR REPLACE INTO sent VALUES (?,?,?,?)", [key, header, body, captured])
    return not old or (header, body) != old[:2]


def publish_bronze(settings):
    path = Path(settings["outbox"])
    state = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}
    if "bronze" in settings:
        root = Path(settings["bronze"])
        files = [(file.parent.name, file) for file in root.glob("*/*.parquet")]
    else:
        files = [(source, file) for source, paths in bronze_snapshots(fingerprint_cache=_FINGERPRINT_CACHE).items()
                 for file in paths]
    extra = {file: source for source, file in additional_snapshots(settings)}
    files.extend((source, file) for file, source in extra.items())
    path.parent.mkdir(parents=True, exist_ok=True)
    db = duckdb.connect(str(path.with_suffix(".duckdb")))
    db.execute("""CREATE TABLE IF NOT EXISTS sent(article_key VARCHAR PRIMARY KEY,
                header VARCHAR,body VARCHAR,captured TIMESTAMPTZ)""")
    # Historical capture first; RSS snapshots can then update the same URL.
    files.sort(key=lambda item: (not (item[1] in extra or item[1].name.startswith("history_")), item[1].name, item[0]))
    stats = dict(snapshots=0, messages=0, skipped_snapshots=0)
    client = None
    metadata_changed = False
    try:
        for source, file in files:
            identity = source + "/" + file.name
            if file in extra:
                identity = file.relative_to(settings.get("bronze", DATA_BRONZE_DIR)).as_posix()
            stamp = file.stat()
            previous = state.get(identity, {})
            if previous.get("size") == stamp.st_size and previous.get("mtime_ns") == stamp.st_mtime_ns:
                stats["skipped_snapshots"] += 1
                continue
            with stage("bronze_read"):
                raw_bytes = file.read_bytes()
            digest = hashlib.sha256(raw_bytes).hexdigest()
            if state.get(identity, {}).get("sha256") == digest:
                state[identity].update(size=stamp.st_size, mtime_ns=stamp.st_mtime_ns)
                metadata_changed = True
                stats["skipped_snapshots"] += 1
                continue
            if client is None:
                client = producer()
            with stage("bronze_read"):
                frame = pl.read_parquet(BytesIO(raw_bytes))
            with stage("bronze_read", frame.height):
                verified = hashlib.sha256(file.read_bytes()).hexdigest()
            if verified != digest:
                raise RuntimeError(f"Bronze changed during reading; retry later: {file}")
            db.execute("BEGIN")
            pending = []
            for index, row in enumerate(frame.iter_rows(named=True)):
                if file in extra:
                    row["source"] = row.get("source") or row.get("source_domain") or source
                    row["link"] = row.get("link") or row.get("url")
                    row["pub_date"] = row.get("pub_date") or row.get("published_at")
                    row["description"] = row.get("description") or ""
                    if file.name == "bodies.parquet" and not row.get("content"):
                        continue
                else:
                    row["source"] = source
                envelope = {"schema_version": 1, "article": row, "bronze_reference": identity + f":{index}",
                            "bronze_sha256": digest, "sent_at": datetime.now(timezone.utc).isoformat()}
                if not measured("normalization", changed_version, db, row, envelope):
                    continue
                pending.append(measured("kafka_producer", client.send, settings["topic"], value=envelope))
                if len(pending) >= 512:
                    for future in pending:
                        with stage("kafka_producer"):
                            future.get(timeout=120)
                    pending.clear()
                stats["messages"] += 1
            with stage("kafka_producer"):
                for future in pending:
                    future.get(timeout=120)
                client.flush(timeout=120)
            db.execute("COMMIT")
            sources = (frame["source"].drop_nulls().unique().to_list()
                       if file in extra and "source" in frame.columns else [source])
            state[identity] = {"source": source, "sources": sorted(sources), "sha256": digest, "rows": frame.height,
                               "size": stamp.st_size, "mtime_ns": stamp.st_mtime_ns,
                               "acknowledged_at": datetime.now(timezone.utc).isoformat()}
            atomic_json(path, state)
            stats["snapshots"] += 1
            print(f"[A2 Bronze->Kafka] {identity} total_sent={stats['messages']}", flush=True)
    finally:
        db.close()
        if client:
            client.close(timeout=15)
    if metadata_changed:
        atomic_json(path, state)
    return stats


def stage_article(article):
    """External crawler interface: persist Bronze first; running service sends it."""
    from config import RSS_SOURCES
    from streaming.message import normalize_article
    from uuid import uuid4
    import os
    row = normalize_article(article)
    directory = Path(RSS_SOURCES[row["source"]]["bronze_dir"])
    directory.mkdir(parents=True, exist_ok=True)
    staged = directory / (uuid4().hex + ".tmp")
    try:
        pl.DataFrame([row], infer_schema_length=None).write_parquet(staged)
        while True:
            name = datetime.now().strftime("%Y%m%d_%H%M%S_%f") + ".parquet"
            try:
                os.link(staged, directory / name)
                break
            except FileExistsError:
                continue
    finally:
        staged.unlink(missing_ok=True)
    return row["article_key"]
