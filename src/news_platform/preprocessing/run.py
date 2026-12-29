import hashlib
from datetime import datetime
from pathlib import Path
import re

from .rss_vnexpress import rss_vnexpress_preprocessor
from .rss_vietnamplus import rss_vietnamplus_preprocessor
from .rss_tuoitre import rss_tuoitre_preprocessor
from .rss_generic import preprocess_rss_source
from .historical import preprocess_historical_files
from news_platform.config import DATA_DIR, DATA_ARTIFACTS_DIR, RSS_SOURCES


def bronze_snapshots(crawled_date: str | None = None, fingerprint_cache=None):
    if crawled_date is None:
        prefix = None
    else:
        date_format = "%Y-%m-%d" if len(crawled_date) == 10 else "%Y-%m-%d %H:%M:%S"
        parsed = datetime.strptime(crawled_date, date_format)
        if parsed.strftime(date_format) != crawled_date:
            raise ValueError("crawled_date must be YYYY-MM-DD or YYYY-MM-DD hh:mm:ss")
        prefix = parsed.strftime("%Y%m%d" if len(crawled_date) == 10 else "%Y%m%d_%H%M%S")

    # Historical exports may be unpacked as data/bronze/bronze/<source>/.
    # Treat that directory as another data root while keeping the usual layout.
    bases = [
        Path(DATA_DIR),
        Path(DATA_DIR) / "bronze",
        *(Path(path) for path in sorted((Path(DATA_ARTIFACTS_DIR) / "diagnostics").glob("*/data"))),
    ]
    discovered = {}
    for base in bases:
        for source in RSS_SOURCES:
            for path in (base / "bronze" / source).glob("*.parquet"):
                if not re.fullmatch(
                    r"(?:\d{8}_\d{6}(?:_\d{6})?|history_\d+_\d+)\.parquet", path.name
                ):
                    continue
                if prefix and not path.stem.startswith(prefix):
                    continue
                identity = (source, path.name)
                stamp = (path.stat().st_size, path.stat().st_mtime_ns)
                cache_key = str(path.resolve())
                previous = (
                    fingerprint_cache.get(cache_key) if fingerprint_cache is not None else None
                )
                digest = (
                    previous[1]
                    if previous and previous[0] == stamp
                    else hashlib.sha256(path.read_bytes()).hexdigest()
                )
                if fingerprint_cache is not None:
                    fingerprint_cache[cache_key] = (stamp, digest)
                if identity in discovered and discovered[identity][1] != digest:
                    raise ValueError(f"Conflicting Bronze snapshots for {source}: {path.name}")
                discovered[identity] = (path, digest)
    return {
        source: [path for (name, _), (path, _) in sorted(discovered.items()) if name == source]
        for source in RSS_SOURCES
    }


def run_preprocessors(crawled_date: str | None = None):
    specialized = {
        "vnexpress": rss_vnexpress_preprocessor,
        "vietnamplus": rss_vietnamplus_preprocessor,
        "tuoitre": rss_tuoitre_preprocessor,
    }
    snapshots = bronze_snapshots(crawled_date)
    for source, paths in snapshots.items():
        if not paths:
            raise FileNotFoundError(f"No Bronze snapshot found for {source}")
        historical = [path for path in paths if path.name.startswith("history_")]
        for path in paths:
            if path in historical:
                continue
            if source in specialized:
                specialized[source](save_file=True, bronze_path=path)
            else:
                preprocess_rss_source(source, save_file=True, bronze_path=path)
        preprocess_historical_files(source, historical)


if __name__ == "__main__":
    run_preprocessors()
