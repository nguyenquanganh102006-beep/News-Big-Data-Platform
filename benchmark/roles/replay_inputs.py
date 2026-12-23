"""P6 frozen input split. W1 was sampled from W3, so overlap and novel traffic differ."""
from hashlib import sha256
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "src"), str(Path(__file__).parent)]

import polars as pl
from experiment import current, digest

HISTORY = "W3-238106-s20261201-frozen-v1"
TRAFFIC = "W1-1000-s20261201-representative-v1"


def source(exp, name):
    directory = exp/"datasets"/name
    meta = json.loads((directory/"manifest.json").read_bytes())
    if meta["id"] != name:
        raise ValueError("Wrong input name")
    for key in ("raw", "reference"):
        if digest(directory/(key+".parquet")) != meta[key+"_sha256"]:
            raise ValueError("Input file changed")
    keys = pl.read_parquet(directory/"reference.parquet", columns=["article_key"])["article_key"]
    if len(keys) != meta["rows"] or keys.null_count() or keys.n_unique() != len(keys):
        raise ValueError("Invalid reference keys")
    return meta, keys


def partition(history, traffic, invalid):
    positions = {key: i for i, key in enumerate(history)}
    if len(positions) != len(history) or not traffic or len(set(traffic)) != len(traffic):
        raise ValueError("Nonunique input or missing traffic")
    if set(traffic) - positions.keys():
        raise ValueError("W1 no longer a subset of W3")
    held = [positions[key] for key in traffic]
    excluded = set(held)
    keep = [i for i in range(len(history)) if i not in excluded]
    mapping = {i: rank for rank, i in enumerate(keep)}
    quarantine = {}
    for item in invalid:
        i = item["row"]
        if i not in mapping or history[i] != item["article_key"] or mapping[i] in quarantine:
            raise ValueError("Unknown or held-out invalid row")
        quarantine[mapping[i]] = item["error"]
    return keep, held, quarantine


def audit(exp):
    meta, all_keys = source(exp, HISTORY)
    live, traffic = source(exp, TRAFFIC)
    validation = exp/"datasets"/HISTORY/"input_validation.json"
    info = json.loads(validation.read_bytes())
    invalid = info["invalid_records"]
    assert len(invalid) == meta["expected_invalid_rows"] == 238
    keep, held, quarantine = partition(all_keys.to_list(), traffic.to_list(), invalid)
    invalid_ids = {r["row"] for r in invalid}
    assert [k for i,k in enumerate(all_keys) if i not in invalid_ids] == info["valid_keys"]
    assert len(held) == 1000 and len(keep) == 237106
    history = pl.scan_parquet(exp/"datasets"/HISTORY/"raw.parquet").with_row_index("__index")
    selection = history.filter(pl.col("__index").is_in(held)).collect()
    ordered = pl.DataFrame({"__index": held}, schema={"__index": pl.UInt32}).join(
        selection, on="__index", how="left", validate="1:1", maintain_order="left").drop("__index")
    traffic_raw = pl.read_parquet(exp/"datasets"/TRAFFIC/"raw.parquet")
    if not ordered.equals(traffic_raw, null_equal=True):
        raise ValueError("W1 differs from the sampled W3 raw rows")
    return dict(history=HISTORY, traffic=TRAFFIC, history_raw_sha256=meta["raw_sha256"],
                traffic_raw_sha256=live["raw_sha256"], history_reference_sha256=meta["reference_sha256"],
                traffic_reference_sha256=live["reference_sha256"], validation_sha256=digest(validation),
                original_history_rows=len(all_keys), overlapping_articles=len(held),
                withheld_history_offsets_in_send_order=held, novel_history_rows=len(keep),
                novel_history_order_sha256=sha256(json.dumps(keep).encode()).hexdigest(),
                invalid_after_holdout=quarantine, live_rows=len(held),
                profiles={"overlap": {"messages":len(all_keys)+len(held), "new_keys":0},
                          "holdout": {"messages":len(keep)+len(held), "new_keys":len(held)}},
                valid_final_keys=len(info["valid_keys"]), exact_raw_match=True)


def iter_input(exp, report, profile, batch_size=2048, *, only=None):
    """Yield bounded input blocks. Only raw fields go to processing."""
    from pyarrow.parquet import ParquetFile
    from replay_generations import Delivery
    if profile not in ("overlap", "holdout") or batch_size <= 0 or only not in (None, HISTORY, TRAFFIC):
        raise ValueError("Invalid traffic profile")
    held = set(report["withheld_history_offsets_in_send_order"]) if profile == "holdout" else set()
    total = report["profiles"][profile]["messages"]
    boundary = total - report["live_rows"]
    offset = boundary if only == TRAFFIC else 0
    for dataset, key in ((HISTORY, "history_raw_sha256"), (TRAFFIC, "traffic_raw_sha256")):
        if only and only != dataset:
            continue
        path = exp/"datasets"/dataset/"raw.parquet"
        if digest(path) != report[key]:
            raise ValueError("Changed raw data")
        index = 0
        with ParquetFile(path) as file:
            for chunk in file.iter_batches(batch_size=batch_size, use_threads=False):
                block = []
                for row in chunk.to_pylist():
                    skip = dataset == HISTORY and index in held
                    index += 1
                    if skip:
                        continue
                    envelope = dict(article=row, bronze_reference="frozen-catalog-raw-fields/"+dataset,
                                    bronze_sha256=report[key], input_kind="catalog_raw_replay", schema_version=1)
                    block.append(Delivery(offset, json.dumps(envelope, ensure_ascii=False, default=str).encode()))
                    offset += 1
                if block:
                    yield dataset, block
        if index != report["original_history_rows" if dataset == HISTORY else "live_rows"]:
            raise ValueError("Unexpected number of raw records")
    if offset != (boundary if only == HISTORY else total):
        raise ValueError("Unexpected replay size")


if __name__ == "__main__":
    report = audit(current(sys.argv[1]).resolve())
    with Path(sys.argv[2]).open("x", encoding="utf8") as out:
        json.dump(report, out, indent=2)
