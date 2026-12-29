"""Collect configured RSS sources directly into immutable HDFS Bronze shards."""

import argparse
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from datetime import datetime, timezone
import json
import logging
import time
from urllib.parse import urlsplit

import polars as pl

from news_platform.config import RSS_SOURCES
from news_platform.ingestion.rss_crawler import crawl_rss
from news_platform.preprocessing.rss_generic import parse_rss_date
from news_platform.storage.medallion import Medallion


LOG = logging.getLogger("news_platform.ingestion.collector")


def fetch_source(name, config):
    frames = []
    for feed in config.get("urls") or [config["url"]]:
        try:
            frame = crawl_rss(
                feed,
                config["meta_keys"],
                config["entry_keys"],
                config["schema"],
                language=config["language"],
            )
            if config.get("domain"):
                domain = config["domain"]
                hosts = config.get("article_hosts", [domain, f"www.{domain}"])
                keep = [urlsplit(url).hostname in hosts for url in frame["link"]]
                frame = frame.filter(pl.Series(keep, dtype=pl.Boolean))
            if not frame.is_empty():
                frames.append(frame)
        except Exception as error:
            LOG.warning("Feed %s failed for %s (%s)", feed, name, type(error).__name__)
    if not frames:
        raise RuntimeError("No configured feed returned articles")
    return pl.concat(frames, how="diagonal_relaxed").unique(subset=["link"], maintain_order=True)


def publish_source(storage, name, frame, captured_at):
    partitions = {}
    for row in json.loads(frame.write_json()):
        stamp = parse_rss_date(row.get("pub_date"))
        day = stamp.astimezone(timezone.utc).date().isoformat() if stamp else "unknown-date"
        row.update(source=name, crawled_at=captured_at.isoformat())
        partitions.setdefault(day, []).append(row)
    for day, articles in partitions.items():
        storage.publish("bronze", day, f"rss/{name}/{captured_at.isoformat()}", articles)
    return frame.height


def collect(storage, sources, workers):
    counts, errors = {}, {}
    # Bound buffered RSS frames even when WebHDFS writes lag behind fetches.
    remaining = iter(dict.fromkeys(sources))
    with ThreadPoolExecutor(max_workers=workers) as pool:
        tasks = {}
        while True:
            while len(tasks) < workers:
                name = next(remaining, None)
                if name is None:
                    break
                tasks[pool.submit(fetch_source, name, RSS_SOURCES[name])] = name
            if not tasks:
                break
            done, _ = wait(tasks, return_when=FIRST_COMPLETED)
            for task in done:
                name = tasks.pop(task)
                try:
                    counts[name] = publish_source(
                        storage, name, task.result(), datetime.now(timezone.utc)
                    )
                except Exception as error:
                    LOG.exception("Bronze collection failed for %s", name)
                    errors[name] = type(error).__name__
    return counts, errors


def main():
    logging.basicConfig(level=logging.INFO)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", action="append", choices=tuple(RSS_SOURCES))
    parser.add_argument("--workers", default=3, type=int)
    parser.add_argument("--interval", default=300, type=int)
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()
    if args.workers < 1 or args.interval < 1:
        parser.error("Workers and interval must be positive")
    storage = Medallion()
    while True:
        start = time.monotonic()
        counts, errors = collect(storage, args.source or tuple(RSS_SOURCES), args.workers)
        print(json.dumps({"published": counts, "errors": errors}), flush=True)
        if args.once:
            if errors:
                raise SystemExit(1)
            return
        time.sleep(max(0, args.interval - (time.monotonic() - start)))


if __name__ == "__main__":
    main()
