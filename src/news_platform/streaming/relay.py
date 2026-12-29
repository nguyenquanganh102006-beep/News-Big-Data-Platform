"""Publish committed Bronze shards to RabbitMQ with publisher confirms."""

import argparse
from datetime import datetime, timezone
import json
import logging
import os
import socket
from pathlib import Path
import time

from news_platform.common.local_orc import read_frame
from news_platform.storage.medallion import Medallion, digest, json_bytes
from news_platform.common.telemetry import stage


QUEUE = "a2.phase7.articles"
DEAD_LETTER = "a2.phase7.invalid"


def mongo():
    from pymongo import MongoClient
    from pymongo.write_concern import WriteConcern

    client = MongoClient(
        os.environ.get("PHASE7_MONGO_URI", "mongodb://mongo:27017/?replicaSet=phase7")
    )
    return client, client.get_database(
        os.environ.get("PHASE7_MONGO_DB", "a2phase7"),
        write_concern=WriteConcern(w="majority", j=True),
    )


def connect_broker():
    import pika

    connection = pika.BlockingConnection(pika.URLParameters(os.environ["PHASE7_RABBIT_URL"]))
    channel = connection.channel()
    channel.queue_declare(queue=QUEUE, durable=True)
    channel.queue_declare(queue=DEAD_LETTER, durable=True)
    channel.confirm_delivery()
    return connection, channel


def envelope(article, manifest_path, manifest, ordinal):
    try:
        article_key = normalized_bronze(article)["article_key"]
    except (ValueError, TypeError, KeyError):
        article_key = ""
    return {
        "schema_version": 2,
        "article": article,
        "article_key": article_key,
        "message_id": digest(json_bytes([manifest_path, manifest["sha256"], ordinal])),
        "bronze_reference": f"{manifest_path}#{ordinal}",
        "bronze_sha256": manifest["sha256"],
    }


def normalized_bronze(article):
    from news_platform.streaming.message import normalize_article

    row = dict(article)
    row["description"] = row.get("description") or ""
    row["content"] = row.get("content") or ""
    row["pub_date"] = str(row.get("pub_date") or "")
    return normalize_article(row)


def relay_once(storage, receipts, publish):
    count = 0
    manifests = iter(storage.manifests("bronze"))
    while True:
        # Time the lazy WebHDFS listing separately from decoding and sending.
        with stage("relay_manifest_scan") as metrics:
            item = next(manifests, None)
            metrics["manifests"] = int(item is not None)
        if item is None:
            break
        path, manifest = item
        # Historical imports are consumed directly by the canonical Batch job.
        # They are not broker deliveries and must never acquire an ACK receipt.
        if manifest.get("observation", "").startswith("history-v4/"):
            continue
        identity = {"_id": path, "sha256": manifest["sha256"]}
        with stage("relay_receipt_lookup"):
            seen = receipts.find_one(identity)
        if seen:
            continue
        with stage("relay_read_shard"):
            rows = storage.rows(manifest)
        for ordinal, article in enumerate(rows):
            with stage("relay_envelope"):
                message = envelope(article, path, manifest, ordinal)
            publish(message)
            count += 1
        with stage("relay_receipt_write"):
            receipts.update_one(
                identity,
                {"$setOnInsert": {"published_at": datetime.now(timezone.utc)}},
                upsert=True,
            )
    return count


def import_snapshot(storage, filename):
    """Import an immutable crawler shard and preserve the original raw rows."""
    from news_platform.preprocessing.rss_generic import parse_rss_date

    data = filename.read_bytes()
    documents = json.loads(read_frame(data).write_json())
    partitions = {}
    for article in documents:
        try:
            stamp = parse_rss_date(normalized_bronze(article)["pub_date"])
            day = stamp.astimezone(timezone.utc).date().isoformat() if stamp else "unknown-date"
        except (ValueError, TypeError, KeyError, AttributeError):
            day = "unknown-date"
        partitions.setdefault(day, []).append(article)
    for day, articles in partitions.items():
        storage.publish("bronze", day, f"{filename.name}-{digest(data)}", articles)
    return len(documents)


def main():
    import pika
    from pymongo.errors import AutoReconnect
    from requests.exceptions import ConnectionError, HTTPError, Timeout

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--import-orc", "--import-parquet", dest="snapshot", type=Path)
    parser.add_argument("--once", action="store_true")
    options = parser.parse_args()
    storage = Medallion()
    if options.snapshot:
        print(f"Imported {import_snapshot(storage, options.snapshot)} Bronze rows", flush=True)
    client, database = mongo()
    try:
        while True:
            connection = None
            try:
                connection, channel = connect_broker()

                def publish(message):
                    with stage("relay_encode"):
                        body = json_bytes(message)
                    # BlockingChannel returns only after a publisher confirm.
                    with stage("relay_publish_confirm") as metrics:
                        metrics["bytes"] = len(body)
                        headers = None
                        if os.getenv("PHASE77_PROFILE") == "1":
                            headers = {"x-phase77-published-ms": time.time_ns() // 1_000_000}
                        channel.basic_publish(
                            exchange="",
                            routing_key=QUEUE,
                            body=body,
                            mandatory=True,
                            properties=pika.BasicProperties(
                                delivery_mode=2,
                                content_type="application/json",
                                message_id=message["message_id"],
                                headers=headers,
                            ),
                        )

                count = relay_once(storage, database["relay_receipts"], publish)
                if count or options.once:
                    print(f"Published {count} article messages", flush=True)
            except (
                AutoReconnect,
                ConnectionError,
                socket.gaierror,
                Timeout,
                HTTPError,
                pika.exceptions.AMQPConnectionError,
            ) as exc:
                if options.once or (
                    isinstance(exc, HTTPError) and not transient_hdfs(exc.response)
                ):
                    raise
                logging.exception(
                    "Temporary relay connection failure; retrying from confirmed manifests"
                )
            finally:
                if connection is not None and connection.is_open:
                    try:
                        connection.close()
                    except pika.exceptions.AMQPConnectionError:
                        logging.warning("Broker disconnected during relay cleanup")
            if options.once:
                return
            time.sleep(5)
    finally:
        client.close()


def transient_hdfs(response):
    return response is not None and (
        response.status_code in {408, 429, 500, 502, 503, 504}
        or (response.status_code == 403 and "SafeModeException" in response.text)
    )


if __name__ == "__main__":
    main()
