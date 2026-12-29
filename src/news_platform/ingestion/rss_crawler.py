from datetime import datetime, timedelta, timezone
from pathlib import Path
import feedparser
import polars as pl
import requests
from urllib.parse import urlsplit
from news_platform.common.bronze_layout import publish
from news_platform.common.local_orc import write_frame
from news_platform.preprocessing.rss_generic import parse_rss_date

from news_platform.config import (
    DEBUG,
    RSS_SOURCES,
    DEFAULT_STRING,
    FEEDPARSER_MAP_FIELDS,
    handleMetadateKey,
    handleColonKey,
    handleDuplicateKey,
    handleConvertCamelToSnake,
)


def crawl_rss(
    rss_url: str,
    meta_keys: list[str],
    entry_keys: list[str],
    Model,
    save_path: str = "",
    language: str = "vi",
) -> pl.DataFrame:
    """
    Params:
        rss_url (str): RSS Feed url (.rss)
        meta_keys (list[str]): Keys of the Feed's metadata
        entry_keys (list[str]): Keys to take from each <item> (entry) in the Feed
        Model (BaseModel): Specific schema of the entry
        save_path (str): Don't save if not specified (empty string)

    Returns:
        articles (pl.DataFrame): List of article
    """

    if DEBUG:
        print(f"[Info] Crawling RSS: {rss_url}")

    response = requests.get(
        rss_url, timeout=(10, 45), headers={"User-Agent": "NewsBigDataPlatform/1.0 RSS reader"}
    )
    response.raise_for_status()
    feed = feedparser.parse(response.content)
    if not feed.get("version") or not feed.entries:
        raise ValueError(f"RSS returned no articles: {rss_url}")

    if DEBUG:
        if feed.bozo:
            print("[Warning] RSS may be invalid")

        print(f"[Info] Title: {feed.feed.get('title', DEFAULT_STRING)}")
        print(f"[Info] Description: {feed.feed.get('description', DEFAULT_STRING)}")

    # Get metadata
    metadata = {}
    for key in meta_keys:
        cleaned_key = handleConvertCamelToSnake(key)
        cleaned_key = handleColonKey(cleaned_key)
        meta_key = handleMetadateKey(cleaned_key)

        if meta_key in metadata.keys():
            meta_key = handleDuplicateKey(meta_key)

        # Handle specific fields converted by library feedparser
        if key in FEEDPARSER_MAP_FIELDS.keys():
            key = FEEDPARSER_MAP_FIELDS[key]

        metadata[meta_key] = feed.feed.get(key, None)

    # Get items
    articles = []
    for entry in feed.entries:
        article = {**metadata}

        for key in entry_keys:
            cleaned_key = handleConvertCamelToSnake(key)
            cleaned_key = handleColonKey(cleaned_key)

            if cleaned_key in article.keys():
                cleaned_key = handleDuplicateKey(cleaned_key)

            # Handle specific fields
            if key in FEEDPARSER_MAP_FIELDS.keys():
                key = FEEDPARSER_MAP_FIELDS[key]

            article[cleaned_key] = entry.get(key, None)

        article["description"] = article.get("description") or entry.get("summary") or ""
        published = article.get("pub_date") or entry.get("updated")
        parsed = parse_rss_date(published)
        if not parsed or not article.get("title") or not article.get("link"):
            continue
        article["pub_date"] = parsed.isoformat()
        content = entry.get("content") or []
        if content:
            article["content"] = content[0].get("value", "")

        # Validate
        article["language"] = language
        articleModel = Model(**article)
        article = articleModel.model_dump()
        if content:
            article["content"] = content[0].get("value", "")

        articles.append(article)

    if DEBUG:
        print(f"[Info] Crawled {len(articles)} items")

    if not articles:
        raise ValueError(f"RSS has no usable dated article: {rss_url}")
    df = pl.DataFrame(articles)

    if save_path:
        target = Path(save_path).with_suffix(".orc")
        write_frame(df, target)
        publish(target)

    return df


def crawl_rss_sources(only_sources=None):
    # Use Vietnam time consistently, independently of the host timezone.
    captured_at = datetime.now(timezone(timedelta(hours=7)))
    timestamp = captured_at.strftime("%Y%m%d_%H%M%S")
    saved = {}
    for name, source in RSS_SOURCES.items():
        if only_sources is not None and name not in only_sources:
            continue
        directory = Path(source["bronze_dir"])
        frames, errors = [], {}
        for url in source.get("urls", [source["url"]]):
            try:
                frame = crawl_rss(
                    url,
                    source["meta_keys"],
                    source["entry_keys"],
                    source["schema"],
                    language=source["language"],
                )
                domain = source.get("domain")
                if domain:
                    frame = frame.filter(
                        pl.col("link").map_elements(
                            lambda link: urlsplit(link).hostname
                            in source.get("article_hosts", [domain, "www." + domain]),
                            return_dtype=pl.Boolean,
                        )
                    )
                if frame.height:
                    frames.append(frame)
            except Exception as error:
                errors[url] = str(error)
        if not frames:
            raise ValueError(f"All feeds failed for {name}: {errors}")
        df = pl.concat(frames, how="diagonal_relaxed").unique(subset=["link"], maintain_order=True)

        # Published files move out of the source directory. Preserve sub-second
        # capture time in their logical name even if the old name is free.
        partitioned = directory.parent.name == "bronze" and directory.name == name
        directory.mkdir(parents=True, exist_ok=True)
        suffix = captured_at.microsecond if partitioned else 0
        for _ in range(1_000_000):
            filename = timestamp if suffix == 0 else f"{timestamp}_{suffix:06d}"
            save_path = directory / f"{filename}.orc"
            try:
                output = save_path.open("xb")
            except FileNotFoundError:
                # A concurrent publisher may have just removed its empty staging folder.
                if directory.exists():
                    raise
                directory.mkdir(parents=True, exist_ok=True)
                continue
            except FileExistsError:
                suffix = (suffix + 1) % 1_000_000
                continue
            try:
                with output:
                    write_frame(df, output)
            except Exception:
                save_path.unlink(missing_ok=True)
                raise
            break
        else:
            raise FileExistsError(f"No available capture name under {directory} for {timestamp}")
        if partitioned:
            save_path = publish(save_path)
            try:
                directory.rmdir()
            except OSError:
                pass  # Another collector or a legacy archive still uses it.
        saved[name] = {"path": str(save_path), "records": df.height, "feed_errors": errors}

        if DEBUG:
            print(f"[Info] Saved {name} df at: {save_path}")
            print(f"[Info] {name}_df.head():")
            print(df.head())
    return saved
