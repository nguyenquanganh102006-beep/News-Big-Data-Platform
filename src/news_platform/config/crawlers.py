import os
import re
import json
from pathlib import Path
from .schemas import (
    RssVnexpressBronzeModel,
    RssVietnamplusBronzeModel,
    RssTuoitreBronzeModel,
    RssDantriBronzeModel,
    RssThanhnienBronzeModel,
    RssBaoxaydungBronzeModel,
    RssTienphongBronzeModel,
    RssBronzeBaseModel,
)
from .main import DATA_BRONZE_DIR, DATA_SILVER_DIR


FEEDPARSER_MAP_FIELDS = {
    "pubDate": "published",
}

RSS_SOURCES = {
    "vnexpress": {
        "url": "https://vnexpress.net/rss/thoi-su.rss",
        "meta_keys": ["title", "description", "pubDate", "generator", "link"],
        "entry_keys": ["title", "description", "pubDate", "link", "guid"],
        "schema": RssVnexpressBronzeModel,
        "bronze_dir": os.path.join(DATA_BRONZE_DIR, "vnexpress"),
        "silver_save_path": os.path.join(DATA_SILVER_DIR, "vnexpress.parquet"),
    },
    "vietnamplus": {
        "url": "https://www.vietnamplus.vn/rss/xahoi/giaothong-358.rss",
        "meta_keys": [
            "title",
            "copyright",
            "link",
            "lastBuildDate",
            "pubDate",
            "description",
            "language",
            "docs",
            "managingEditor",
            "webMaster",
            "ttl",
            "atom:link",
        ],
        "entry_keys": ["title", "description", "pubDate", "updated", "link", "atom:link", "guid"],
        "schema": RssVietnamplusBronzeModel,
        "bronze_dir": os.path.join(DATA_BRONZE_DIR, "vietnamplus"),
        "silver_save_path": os.path.join(DATA_SILVER_DIR, "vietnamplus.parquet"),
    },
    "tuoitre": {
        "url": "https://tuoitre.vn/thoi-su.rss",
        "meta_keys": [
            "title",
            "description",
            "link",
            "language",
            "copyright",
            "lastBuildDate",
            "docs",
            "generator",
            "ttl",
        ],
        "entry_keys": ["title", "description", "pubDate", "link", "author"],
        "schema": RssTuoitreBronzeModel,
        "bronze_dir": os.path.join(DATA_BRONZE_DIR, "tuoitre"),
        "silver_save_path": os.path.join(DATA_SILVER_DIR, "tuoitre.parquet"),
    },
    "dantri": {
        "url": "https://dantri.com.vn/rss/thoi-su.rss",
        "meta_keys": [
            "title",
            "atom:link",
            "link",
            "description",
            "lastBuildDate",
            "pubDate",
            "language",
            "copyright",
            "sy:updatePeriod",
            "sy:updateFrequency",
            "ttl",
        ],
        "entry_keys": ["title", "description", "pubDate", "link", "guid", "dc:creator", "category"],
        "schema": RssDantriBronzeModel,
        "bronze_dir": os.path.join(DATA_BRONZE_DIR, "dantri"),
        "silver_save_path": os.path.join(DATA_SILVER_DIR, "dantri.parquet"),
    },
    "thanhnien": {
        "url": "https://thanhnien.vn/rss/xe/xe-giao-thong.rss",
        "meta_keys": [
            "title",
            "link",
            "description",
            "atom:link",
            "copyright",
            "generator",
            "pubDate",
            "language",
            "lastBuildDate",
            "atom:link",
            "ttl",
        ],
        "entry_keys": ["title", "description", "pubDate", "link", "guid"],
        "schema": RssThanhnienBronzeModel,
        "bronze_dir": os.path.join(DATA_BRONZE_DIR, "thanhnien"),
        "silver_save_path": os.path.join(DATA_SILVER_DIR, "thanhnien.parquet"),
    },
    "baoxaydung": {
        "url": "https://baoxaydung.vn/rss/an-toan-giao-thong/giao-thong-24h.rss",
        "meta_keys": [
            "title",
            "link",
            "description",
            "atom:link",
            "copyright",
            "generator",
            "pubDate",
            "language",
            "lastBuildDate",
            "atom:link",
            "ttl",
        ],
        "entry_keys": ["title", "description", "pubDate", "link", "guid"],
        "schema": RssBaoxaydungBronzeModel,
        "bronze_dir": os.path.join(DATA_BRONZE_DIR, "baoxaydung"),
        "silver_save_path": os.path.join(DATA_SILVER_DIR, "baoxaydung.parquet"),
    },
    "tienphong": {
        "url": "https://tienphong.vn/rss/nstd-giao-thong-do-thi-244.rss",
        "meta_keys": [
            "title",
            "copyright",
            "link",
            "lastBuildDate",
            "pubDate",
            "description",
            "language",
            "docs",
            "managingEditor",
            "webMaster",
            "ttl",
            "atom:link",
        ],
        "entry_keys": ["title", "description", "pubDate", "updated", "link", "atom:link", "guid"],
        "schema": RssTienphongBronzeModel,
        "bronze_dir": os.path.join(DATA_BRONZE_DIR, "tienphong"),
        "silver_save_path": os.path.join(DATA_SILVER_DIR, "tienphong.parquet"),
    },
}

# Verified publisher feeds are versioned separately from the seven legacy schemas.
PUBLISHER_REGISTRY = (
    json.loads((Path(__file__).with_name("publisher_feeds.json")).read_text(encoding="utf-8"))
    if Path(__file__).with_name("publisher_feeds.json").exists()
    else []
)
for publisher in PUBLISHER_REGISTRY:
    if publisher["status"] != "active":
        continue
    name = publisher["source"]
    if name in RSS_SOURCES:
        RSS_SOURCES[name].update(
            url=publisher["feeds"][0],
            urls=publisher["feeds"],
            domain=publisher["domain"],
            article_hosts=publisher["article_hosts"],
        )
        continue
    RSS_SOURCES[name] = {
        "url": publisher["feeds"][0],
        "urls": publisher["feeds"],
        "domain": publisher["domain"],
        "article_hosts": publisher["article_hosts"],
        "meta_keys": ["title", "description", "link"],
        "entry_keys": ["title", "description", "pubDate", "link"],
        "schema": RssBronzeBaseModel,
        "bronze_dir": os.path.join(DATA_BRONZE_DIR, name),
        "silver_save_path": os.path.join(DATA_SILVER_DIR, name + ".parquet"),
    }

for _source in RSS_SOURCES.values():
    _source["language"] = "vi"


HTML_SOURCES = {
    "vnexpress": {
        "url": "https://vnexpress.net/tag/tai-nan-giao-thong-1621979",
    },
    "vietnamplus": {
        "url": "https://www.vietnamplus.vn/tag/tai-nan-giao-thong-tag2648.vnp",
    },
    "dantri": {
        "url": "https://dantri.com.vn/tim-kiem/tai%2Bn%E1%BA%A1n%2Bgiao%2Bth%C3%B4ng.htm",
    },
}


def handleMetadateKey(key: str) -> str:
    """
    e.g. key -> meta_key
    """
    return "meta_" + key


def handleColonKey(key: str) -> str:
    """
    e.g. atom:link -> atom_link
    """
    return "_".join(key.split(":"))


def handleDuplicateKey(key: str) -> str:
    """
    e.g. key -> key_2, key_1 -> key_2, key_9 -> key_10
    """

    if key[-1].isdigit():
        idx = int(key[-1]) + 1
        if idx == 10:
            idx = 0
            key = handleDuplicateKey(key[:-1])
        idx = str(idx)
    else:
        idx = "_2"
    return key + idx


def handleConvertCamelToSnake(key: str) -> str:
    """
    e.g. pubDate -> pub_date
    """
    return re.sub(r"([A-Z])", r"_\1", key).lower().lstrip("_")
