"""Export the current MongoDB incident tables as local ORC snapshots."""

import argparse
from pathlib import Path
from tempfile import TemporaryDirectory

from bson import BSON

from news_platform.storage.backup import _export_table
from news_platform.storage.medallion import Medallion, json_bytes
from news_platform.streaming.relay import mongo


class LocalStorage:
    def __init__(self, root):
        self.root = root.resolve(strict=True)

    def read(self, key):
        return (self.root / key).read_bytes()

    def publish(self, key, data):
        path = self.root / key
        if path.resolve() != path or not path.is_relative_to(self.root):
            raise ValueError(key)
        path.parent.mkdir(parents=True, exist_ok=True)
        if path.exists():
            if path.read_bytes() != data:
                raise ValueError(f"Conflicting snapshot file: {path}")
            return
        with TemporaryDirectory(dir=path.parent) as tmp:
            temp = Path(tmp) / path.name
            temp.write_bytes(data)
            temp.replace(path)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("data"))
    args = parser.parse_args()
    client, database = mongo()
    files = LocalStorage(args.output)
    with client, TemporaryDirectory() as tmp:
        folder = Path(tmp)
        tables = ("events", "articles", "links", "reviews")
        with client.start_session(snapshot=True) as session:
            revision = database.head.find_one({"_id": "gold"}, session=session)["revision"]
            if revision <= 0:
                raise ValueError("Gold has no committed data")
            for name in tables:
                with (folder / name).open("xb") as stream:
                    for row in database[name].find(session=session).sort("_id", 1):
                        stream.write(BSON.encode(row))
        storage = Medallion(files)
        results = {name: _export_table(storage, name, folder / name, revision) for name in tables}
        files.publish(
            f"gold/snapshots/{revision}/local-export.json",
            json_bytes({"revision": revision, "tables": results}),
        )
        print(revision, {name: result["documents"] for name, result in results.items()})


if __name__ == "__main__":
    main()
