"""Build an exact set of normalized URL fingerprints for the historical backfill."""

from hashlib import sha256
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
from news_platform.preprocessing.utils import dedup_normalize_article_url

HOME = ROOT / "data_artifacts/history_500k"
BRONZE = ROOT / "data/bronze"


def key(link):
    url = dedup_normalize_article_url(link)
    if not url:
        return None
    return sha256(url.split("://", 1)[1].removeprefix("www.").encode()).digest()[:16]


def inventory():
    from pyarrow import orc, parquet
    from news_platform.common.local_files import table_paths
    from news_platform.matching.locking import writer_lock

    HOME.mkdir(exist_ok=True, parents=True)
    with writer_lock(HOME / "inventory"):
        hashes = set()
        art = ROOT / "data_artifacts"
        # Bronze is authoritative. A2 merged Gold contains only accidents,
        # so using its links as the catalog would miss most of the corpus.
        files = sorted(table_paths(BRONZE, "**/*"))
        pointer = art / "dashboard_current.json"
        if pointer.is_file():
            current = json.loads(pointer.read_bytes())
            legacy = art / current["path"] / "articles.parquet"
            if legacy.is_file():
                files.append(legacy)
        for i, file in enumerate(files):
            if file.name.startswith("backfill500k_") or file.stem == "discovered":
                continue
            with file.open("rb") as stream:
                if file.suffix == ".orc":
                    reader = orc.ORCFile(stream)
                    names = reader.schema.names
                else:
                    reader = parquet.ParquetFile(stream)
                    names = reader.schema_arrow.names
                field = next((name for name in ("link", "url") if name in names), None)
                if not field or "title" not in names:
                    continue
                # ORC projects columns in file order. Select by name, never by position.
                table = reader.read(columns=[field, "title"])
                for link, title in zip(table[field].to_pylist(), table["title"].to_pylist()):
                    if title and (value := key(link)):
                        hashes.add(value)
            if i % 1000 == 0:
                print(i, len(files), len(hashes), flush=True)
        temp = HOME / "existing.tmp"
        temp.write_bytes(b"".join(hashes))
        temp.replace(HOME / "existing_articles.bin")
        print("indexed", len(hashes), flush=True)


if __name__ == "__main__":
    inventory()
