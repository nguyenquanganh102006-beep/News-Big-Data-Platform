"""Build isolated, reproducible analytics projections from the frozen physical inputs."""
import argparse
import gc
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from . import LOCKS, NAMES, ROOT, SIZES, VERSION


def distribution(events, articles, catalog):
    def counts(series, top=None):
        result = series.value_counts().sort(["count",series.name],descending=[True,False])
        return {str(value):count for value,count in (result.head(top) if top else result).iter_rows()}
    return dict(article_language=counts(articles["language"]),top_sources=counts(articles["source"],10),
                source_count=articles["source"].n_unique(),country=counts(events["country"]),
                event_language=counts(events["languages"]),article_count=counts(events["article_count"]),
                multi_article=(events["article_count"]>1).sum(),silver_labels=counts(catalog["accident_label"]),
                first_publication_month=counts(events["first_published_at"].dt.strftime("%Y-%m")),
                missing={name:events[name].null_count() for name in
                         ("total_fatalities","total_injuries","incident_date","city","country")})


def materialize(size, frames, source, staged):
    import pyarrow
    import pyarrow.parquet as pq
    from phase6.layers import bronze
    from .synthetic import SEED
    from .validator import validate, file_digest, fingerprint

    rows = validate(frames)
    events = frames["events"]
    synthetic = size!="S"
    if events.height!=SIZES[size]:
        raise ValueError("Wrong event count")
    inputs = {}
    staged.mkdir()
    for table in NAMES:
        path = staged/f"{table}.parquet"
        pq.write_table(frames[table].to_arrow(), path, compression="snappy",
                       use_dictionary=False, row_group_size=8192, version="2.6")
        inputs[table] = dict(bytes=path.stat().st_size,sha256=file_digest(path))
    original = json.loads(Path("phase6/data/manifest.json").read_bytes())
    audit, _ = bronze()
    if audit["csv_sha256_lf"] != original["bronze"]["csv_sha256_lf"]:
        raise ValueError("Bronze reference changed")
    span = events["first_published_at"]
    meta = dict(size=size, id=f"analytics-{VERSION}-{size}-{source['snapshot_id']}",
                reference_version=VERSION, source=source["snapshot_id"],source_checksum=source["checksum"],
                synthetic=synthetic, synthetic_event_fraction=int(synthetic), production_allowed=False,
                random_seed=SEED if synthetic else None, rows=rows, watermark=source["publication"],
                gold_time_span_utc=[span.min().isoformat(),span.max().isoformat()],
                bronze=dict(id=audit["snapshot"],same_cohort=False,mode="independent_preaggregated",
                            checksum=fingerprint(audit["csv_sha256_lf"])),
                silver_background="rekeyed fixed non-eligible population" if synthetic else "published",
                updates=dict(workload="AQ8",reference_version=VERSION,initial_revision=0),
                distribution=distribution(events,frames["articles"],frames["catalog"]),
                bytes=sum(f["bytes"] for f in inputs.values()),files=inputs,
                storage=f"pyarrow {pyarrow.__version__}, Parquet 2.6 Snappy")
    meta["checksum"] = fingerprint(meta)
    (staged/"manifest.json").write_text(json.dumps(meta,indent=2,sort_keys=True,ensure_ascii=False)
                                         +"\n",encoding="utf8")
    return meta


def build(sizes, check):
    from phase6.inventory import read
    from .synthetic import generate
    from .validator import read_verified
    original = json.loads(Path("phase6/data/manifest.json").read_bytes())
    ROOT.mkdir(parents=True,exist_ok=True)
    LOCKS.mkdir(parents=True,exist_ok=True)
    base = None
    for size in sizes:
        if size not in SIZES:
            raise ValueError("Unexpected dataset")
        check()
        lock, destination = LOCKS/f"{size}.json", ROOT/size
        if destination.exists():
            read_verified(destination,json.loads(lock.read_bytes()))
            print(size,"already verified",flush=True)
            continue
        if base is None:
            base, source = read()
            if source["checksum"]!=original["checksum"] or source["rows"]!=original["rows"]:
                raise ValueError("Real input drift")
            check()
        with TemporaryDirectory(dir=ROOT) as tmp:
            staged = Path(tmp)/size
            frames = base if size=="S" else generate(base,SIZES[size])
            check()
            meta = materialize(size,frames,source,staged)
            del frames
            gc.collect()
            if lock.exists() and json.loads(lock.read_bytes())!=meta:
                raise ValueError("Immutable dataset changed. Review inputs and version before rebuilding.")
            check()
            read_verified(staged,meta)
            if not lock.exists():
                with lock.open("xb") as dest:
                    dest.write((staged/"manifest.json").read_bytes())
            staged.rename(destination)
            print(size,meta["checksum"],meta["rows"],meta["bytes"],flush=True)


def main():
    from phase6.guard import check, protect
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--size",choices=[*SIZES,"all"],default="S")
    args = parser.parse_args()
    protect()
    build(SIZES if args.size=="all" else [args.size],check)


if __name__=="__main__":
    main()
