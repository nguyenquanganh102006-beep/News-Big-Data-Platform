"""Compare ordered, provenance-preserving Silver reads on a disposable sweep."""

from argparse import ArgumentParser
import json
import re
from time import perf_counter

from news_platform.storage.compact import compact_partition, read_partition
from news_platform.storage.medallion import Medallion, digest, json_bytes


def verify(storage, limit):
    if not re.fullmatch(r"/sweep77_[0-9a-f]{16}", storage.hdfs.root):
        raise ValueError("Only a scratch pilot namespace is allowed")
    layer = "silver/stream"
    parts = sorted({"/".join(path.split("/")[2:4]) for path, _ in storage.manifests(layer)})
    if not parts:
        raise ValueError("Missing Silver")
    result = []
    for part in parts:
        before = [(p, m, storage.rows(m)) for p, m in storage.manifests(layer, part)]
        start = perf_counter()
        report = compact_partition(storage, layer, part, min_shards=limit)
        report["seconds"] = perf_counter() - start
        opened = []
        original = storage.hdfs.read

        def observe(key):
            if key.endswith(".orc"):
                opened.append(key)
            return original(key)

        storage.hdfs.read = observe
        try:
            after = list(read_partition(storage, layer, part))
        finally:
            storage.hdfs.read = original
        if json_bytes(before) != json_bytes(after):
            raise AssertionError("Silver payload or provenance changed")
        result.append(
            dict(
                report,
                sha256=digest(json_bytes(before)),
                orc_opens=len(opened),
                rows=sum(len(r) for _, _, r in before),
            )
        )
    return {"source": storage.hdfs.root, "min_shards": limit, "partitions": result}


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--isolated", action="store_true", required=True)
    parser.add_argument("--min-shards", type=int, default=8)
    args = parser.parse_args()
    print(json.dumps(verify(Medallion(), args.min_shards)))
