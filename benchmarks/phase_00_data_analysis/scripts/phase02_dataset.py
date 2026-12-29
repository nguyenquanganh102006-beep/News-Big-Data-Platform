"""Rebuild or verify the frozen A2 inputs without starting any service."""
import argparse
import csv
from collections import Counter
from datetime import datetime, timedelta
from hashlib import sha256
from io import StringIO
import json
from pathlib import Path
from statistics import median
import sys
from tempfile import TemporaryDirectory

import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from preprocessors.rss_generic import parse_rss_date
from streaming.message import normalize_article

REFERENCE = ROOT / "docs/benchmark/phase_0_2"
DATA = ROOT / "data_artifacts/phase_0_2"
SPLITS = ("history", "normal", "stress_history", "stress")


def encode(value):
    return (json.dumps(value, ensure_ascii=False, sort_keys=True, allow_nan=False,
                       separators=(",", ":")) + "\n").encode()


def checksum(path):
    h = sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1048576), b""):
            h.update(chunk)
    return h.hexdigest()


def windows(cfg):
    start, end, stop = (datetime.fromisoformat(cfg[k])
                        for k in ("normal_start", "normal_end", "stress_end"))
    span = timedelta(hours=cfg["batch_hours"])
    if end - start != timedelta(seconds=86400) or stop <= end or span != timedelta(hours=72):
        raise ValueError("invalid timeline")
    return dict(history=(start-span, start), normal=(start, end),
                stress_history=(end-span, end), stress=(end, stop))


def bronze_rows(root, paths, bounds):
    lo, hi = bounds["history"][0], bounds["stress"][1]
    for filename in paths:
        path = (root / filename).resolve()
        if not path.is_relative_to(root.resolve()) or path.suffix != ".parquet":
            raise ValueError(filename)
        with pq.ParquetFile(path) as parquet:
            index = -1
            for batch in parquet.iter_batches(batch_size=512, use_threads=False):
                for row in batch.to_pylist():
                    index += 1
                    pub = parse_rss_date(row.get("pub_date") or row.get("published_at"))
                    if pub is None or not lo <= pub < hi:
                        continue
                    if path.name == "bodies.parquet" and not row.get("content"):
                        continue  # same exclusion as the A2 Producer
                    source = path.parent.name
                    if filename.startswith(("history_", "english/")):
                        source = row.get("source") or row.get("source_domain") or source
                    row.update(source=source, link=row.get("link") or row.get("url"),
                               pub_date=row.get("pub_date") or row.get("published_at"))
                    row = json.loads(json.dumps(row, default=lambda v: v.isoformat(), allow_nan=False))
                    yield {"id": f"{filename}:{index}", "article": row}


def identify(item):
    row = item["article"]
    validated = normalize_article(dict(row, description=row.get("description") or ""))
    pub = parse_rss_date(row["pub_date"])
    cap = parse_rss_date(row.get("crawled_at") or row.get("collected_at") or row.get("system_created_at"))
    if not pub or not cap:
        raise ValueError("missing time for " + item["id"])
    return dict(item, article_key=validated["article_key"], language=validated["language"],
                published_at=pub.isoformat(timespec="microseconds"),
                captured_at=cap.isoformat(timespec="microseconds"),
                url_id=sha256(validated["normalized_url"].encode()).hexdigest())


def stats(rows):
    result = {"rows": len(rows), "article_keys": len({r["article_key"] for r in rows}),
              "urls": len({r["url_id"] for r in rows}),
              "languages": Counter(r["language"] for r in rows),
              "sources": Counter(r["article"]["source"] for r in rows),
              "utc_hours": Counter(r["published_at"][:13] for r in rows)}
    result["duplicate_url_rows"] = len(rows) - result["urls"]
    for field in ("title", "description", "content"):
        values = sorted(len((r["article"].get(field) or "").strip()) for r in rows)
        nonempty = [n for n in values if n]
        result[field] = dict(missing=len(values)-len(nonempty),
                             median=median(nonempty) if nonempty else None,
                             p95=nonempty[(95*len(nonempty)-1)//100] if nonempty else None,
                             max=max(values))
    return result


def split(rows, bounds):
    groups = {name: [] for name in SPLITS}
    ids = set()
    for r in rows:
        if r["id"] in ids:
            raise ValueError("duplicate observation " + r["id"])
        ids.add(r["id"])
        t = datetime.fromisoformat(r["published_at"])
        names = [name for name, (start, end) in bounds.items() if start <= t < end]
        if not names:
            raise ValueError("out of range " + r["id"])
        for name in names:
            groups[name].append(r)
    for name, past in (("normal", "history"), ("stress", "stress_history")):
        if {r["url_id"] for r in groups[name]} & {r["url_id"] for r in groups[past]}:
            raise ValueError("history leakage in " + name)
    return groups


def prepare(rows, cfg):
    items = sorted((identify(r) for r in rows), key=lambda r: tuple(r[k] for k in cfg["order"]))
    groups = split(items, windows(cfg))
    for s in cfg["scenarios"].values():
        if s["unit"] == "input_rows" and len(groups[s["new"]]) != s["expected"]:
            raise ValueError(f"unexpected {s['new']} row count {len(groups[s['new']])}")
    return items, groups


def metadata(items, groups, folder, reference):
    csv_text = StringIO()
    writer = csv.writer(csv_text, lineterminator="\n")
    writer.writerow(["id", "article_key", "url_id", "published_at", "sha256", *SPLITS])
    membership = [{r["id"] for r in groups[k]} for k in SPLITS]
    for r in items:
        writer.writerow([r["id"], r["article_key"], r["url_id"], r["published_at"],
                         sha256(encode(r)).hexdigest(), *(int(r["id"] in s) for s in membership)])
    ids = csv_text.getvalue().encode()
    manifest = dict(schema=1, corpus_rows=len(items), ids_sha256=sha256(ids).hexdigest(),
                    config_sha256=checksum(reference/"config.json"),
                    sources_sha256=checksum(reference/"sources.txt"),
                    splits={k: dict(stats(v), sha256=checksum(folder/(k+".jsonl")))
                            for k, v in groups.items()})
    return ids, manifest


def validate(items, groups, folder, ref):
    ids, manifest = metadata(items, groups, folder, ref)
    if ids != (ref/"ids.csv").read_bytes().replace(b"\r\n", b"\n"):
        raise ValueError("ID list or input payload changed")
    if manifest != json.loads((ref/"manifest.json").read_bytes()):
        raise ValueError("manifest mismatch")
    return manifest


def build(root, destination, ref=REFERENCE, freeze=False):
    cfg = json.loads((ref/"config.json").read_bytes())
    paths = (ref/"sources.txt").read_text(encoding="utf8").splitlines()
    if sorted(set(paths)) != paths:
        raise ValueError("source list must be sorted and unique")
    if destination.exists():
        raise FileExistsError(f"refusing to overwrite {destination}")
    if freeze and any((ref/name).exists() for name in ("ids.csv", "manifest.json")):
        raise FileExistsError("reference already frozen")
    items, groups = prepare(bronze_rows(root, paths, windows(cfg)), cfg)
    destination.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=destination.parent) as temp:
        folder = Path(temp)/"dataset"
        folder.mkdir()
        for name, rows in groups.items():
            with (folder/(name+".jsonl")).open("wb") as f:
                f.writelines(map(encode, rows))
        if freeze:
            ids, manifest = metadata(items, groups, folder, ref)
            (ref/"ids.csv").write_bytes(ids)
            (ref/"manifest.json").write_bytes((json.dumps(manifest, sort_keys=True, indent=2)+"\n").encode())
        validate(items, groups, folder, ref)
        folder.rename(destination)


def verify(folder, ref=REFERENCE):
    cfg = json.loads((ref/"config.json").read_bytes())
    expected = json.loads((ref/"manifest.json").read_bytes())
    for name in SPLITS:
        if checksum(folder/(name+".jsonl")) != expected["splits"][name]["sha256"]:
            raise ValueError("checksum mismatch: " + name)

    def originals():
        for name in ("history", "normal", "stress"):
            with (folder/(name+".jsonl")).open(encoding="utf8") as stream:
                for line in stream:
                    row = json.loads(line)
                    yield {"article": row["article"], "id": row["id"]}

    items, groups = prepare(originals(), cfg)
    for name, rows in groups.items():
        with (folder/(name+".jsonl")).open("rb") as stream:
            if any(stream.readline() != encode(r) for r in rows) or stream.read(1):
                raise ValueError("timeline mismatch: " + name)
    return validate(items, groups, folder, ref)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["build", "verify", "freeze"])
    parser.add_argument("--bronze", type=Path, default=ROOT/"data/bronze")
    parser.add_argument("--output", type=Path, default=DATA)
    args = parser.parse_args()
    if args.action != "verify":
        build(args.bronze, args.output, freeze=args.action == "freeze")
    for name, info in verify(args.output)["splits"].items():
        print(name, info["rows"], info["urls"], info["languages"], info["sha256"])
