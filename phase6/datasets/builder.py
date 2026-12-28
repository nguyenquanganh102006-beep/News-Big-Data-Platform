"""Build isolated, reproducible analytics projections from the frozen physical inputs."""
import argparse
import gc
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from . import locations, NAMES, ROOT, SIZES, VERSION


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


def materialize(size, frames, source, staged, axis="e2e"):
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
    if synthetic:
        meta.update(id=f"analytics-v3-{axis}-{size}-{source['snapshot_id']}",
                    generator_version=3,scale_axis=axis,
                    silver_background="scaled by event ratio" if axis=="e2e" else "fixed",
                    logical_bytes={k:f.estimated_size() for k,f in frames.items()},
                    payload_bytes={c:frames[t][c].str.len_bytes().sum() for t,c in (
                        ("articles","extraction_payload"),("extracted","evidence_json"),
                        ("events","aggregation_evidence"),("articles","title"),("articles","description"))},
                    casualties={k:events[k].value_counts().sort(k).to_dicts()
                                for k in ("total_fatalities","total_injuries")})
    meta["checksum"] = fingerprint(meta)
    (staged/"manifest.json").write_text(json.dumps(meta,indent=2,sort_keys=True,ensure_ascii=False)
                                         +"\n",encoding="utf8")
    return meta


def build(sizes, check, axis="e2e"):
    from phase6.inventory import read
    from .synthetic import generate
    from .validator import read_verified
    original = json.loads(Path("phase6/data/manifest.json").read_bytes())
    ROOT.mkdir(parents=True,exist_ok=True)
    base = None
    for size in sizes:
        if size not in SIZES:
            raise ValueError("Unexpected dataset")
        check()
        destination, lock = locations(size,axis)
        destination.parent.mkdir(parents=True,exist_ok=True)
        lock.parent.mkdir(parents=True,exist_ok=True)
        if destination.exists():
            read_verified(destination,json.loads(lock.read_bytes()))
            print(size,"already verified",flush=True)
            continue
        if base is None:
            if size=="S":
                base, source = read()
            else:
                from . import load
                base, source = load("S"), original
            if source["checksum"]!=original["checksum"] or source["rows"]!=original["rows"]:
                raise ValueError("Real input drift")
            check()
        with TemporaryDirectory(dir=ROOT) as tmp:
            staged = Path(tmp)/size
            frames = base if size=="S" else generate(base,SIZES[size],axis=axis)
            check()
            if size!="S":
                for name,column in (("articles","extraction_payload"),("events","aggregation_evidence"),
                                    ("extracted","evidence_json")):
                    mean=base[name][column].str.len_bytes().mean()
                    measured=frames[name][column].str.len_bytes().mean()
                    if mean and (not measured or not .8 <= measured/mean <= 1.2):
                        raise ValueError(f"Payload drift at {name}.{column}")
            meta = materialize(size,frames,source,staged,axis=axis)
            del frames
            gc.collect()
            if lock.exists() and json.loads(lock.read_bytes())!=meta:
                raise ValueError("Immutable dataset changed. Review inputs and version before rebuilding.")
            check()
            verified = read_verified(staged,meta)
            del verified
            gc.collect()
            if not lock.exists():
                with lock.open("xb") as dest:
                    dest.write((staged/"manifest.json").read_bytes())
            staged.rename(destination)
            print(size,meta["checksum"],meta["rows"],meta["bytes"],flush=True)


def main():
    from phase6.guard import check, protect
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--size",choices=[*SIZES,"all"],default="S")
    parser.add_argument("--axis",choices=("gold","e2e"),default="e2e")
    args = parser.parse_args()
    protect()
    if args.size!="S":
        from phase6.benchmark.launch import guard
        guard("datasets")
    for size in (("S","M","L") if args.size=="all" else [args.size]):
        build([size],lambda: check(large_dataset=size=="L"),args.axis)


if __name__=="__main__":
    main()
