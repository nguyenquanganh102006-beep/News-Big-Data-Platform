"""P6 W3+W1 isolated serving replay. One profile and strategy per worker."""
import argparse
import gzip
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import perf_counter
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT/"src"), str(Path(__file__).parent)]

import duckdb
from a2.config import atomic_json
from experiment import core_fingerprint, current, digest, freeze_harness
from replay_inputs import audit, HISTORY
from replay_ledger import verify
from replay_mixed import execute, journal
from replay_reader import DashboardReader
from replay_traffic import Traffic


def signature(value):
    return sha256(json.dumps(value, sort_keys=True, ensure_ascii=False,
                             separators=(",", ":")).encode()).hexdigest()


def materialize(exp, path, directory, gold_only=False):
    from auxiliary import activate_frozen
    from replay_w5 import project, project_prepared
    annotations = activate_frozen(exp)
    if gold_only:
        import polars as pl
        from cuda_check import prime
        silver = directory/"silver"
        catalog = pl.read_parquet(silver/"catalog.parquet")
        paths = {name:silver/"accidents"/(name+".parquet")
                 for name in sorted(catalog["source"].unique().to_list())}
        atomic_json(directory/"accelerator.json",prime())
        answer = project_prepared(catalog, paths, directory, "v1")
        write_answer(directory, catalog, answer)
        return
    with journal(path) as state:
        frame = state.frame()
    if os.environ.get("ROLE_CUDA")=="1":
        from a2.processing import prepare
        prepare(frame, directory/"silver", annotations=annotations, enrich=False)
        # Release all classification allocations before opening the CUDA session.
        os.execv(sys.executable, [sys.executable, str(Path(__file__).resolve()), str(exp),
                                  "--project", str(path), str(directory), "--gold-only"])
    answer = project(frame, directory, "v1", annotations)
    write_answer(directory, frame, answer)


def write_answer(directory, frame, answer):
    with duckdb.connect(str(directory/"gold.duckdb"), read_only=True) as db:
        keys = [r[0] for r in db.execute("SELECT article_key FROM stream_receipts ORDER BY 1").fetchall()]
    if keys != sorted(frame["article_key"].to_list()):
        raise ValueError("Missing or extra Gold receipts")
    atomic_json(directory/"answer.json", dict(answer=answer, keys_sha256=signature(keys)))


class Published:
    """Immutable Gold generations. Only the private pointer is replaced."""

    def __init__(self, root):
        self.root = root
        self.pointer = root/"current.json"

    def current(self):
        if not self.pointer.exists():
            return None
        active = json.loads(self.pointer.read_bytes())
        folder = (self.root/active["id"]).resolve()
        if folder.parent != self.root.resolve():
            raise ValueError("Invalid serving directory")
        return active


def serve(exp, root, traffic, strategy, expected_bad, valid_keys):
    source = Published(root)
    receipts = []
    initial_keys = len(valid_keys)-traffic.new
    prior = None

    def publish(path, end):
        nonlocal prior
        start = perf_counter()
        with duckdb.connect(str(path),read_only=True) as db:
            revision = db.execute("SELECT value FROM runtime_meta WHERE key='revision'").fetchone()[0]
            count = db.execute("SELECT count(*) FROM kafka_messages").fetchone()[0]
            keys = [r[0] for r in db.execute("SELECT article_key FROM raw_articles ORDER BY 1").fetchall()]
        if count != end or len(keys) != revision or revision != initial_keys+min(end-traffic.boundary,traffic.new):
            raise ValueError("Unexpected committed prefix")
        key_hash = signature(keys)
        del keys
        directory = root/uuid4().hex
        directory.mkdir()
        gold = directory/"gold.duckdb"
        reuse = prior is not None and prior["revision"] == revision
        if reuse:
            if traffic.new or prior["keys_sha256"] != key_hash:
                raise ValueError("Only unchanged overlap may reuse Gold")
            gold.hardlink_to(root/prior["id"]/gold.name)
            answer = prior["answer"]
        else:
            # Release the model and Silver allocations between bounded worker runs.
            subprocess.run([sys.executable, str(Path(__file__).resolve()), str(exp),
                            "--project", str(path), str(directory)], check=True)
            generated = json.loads((directory/"answer.json").read_bytes())
            if generated["keys_sha256"] != key_hash:
                raise ValueError("Gold is not from the current journal")
            answer = generated["answer"]
        checksum = digest(gold)
        if reuse and checksum != prior["files"][gold.name]:
            raise ValueError("Reused generation changed")
        active = dict(id=directory.name, parent=prior["id"] if prior else None, end=end,
                      version="v1", revision=revision, keys_sha256=key_hash, answer=answer,
                      files={gold.name:checksum})
        atomic_json(source.pointer, active)
        receipt = reader.wait(active["id"], timeout=180)
        if os.environ.get("ROLE_CUDA")=="1" and not reuse:
            receipt["accelerator"]=json.loads((directory/"accelerator.json").read_bytes())
        if receipt["read_s"] < start or receipt["end"] != end:
            raise ValueError("Out-of-order serving receipt")
        receipt.update(new_live_keys=revision-initial_keys, reused=reuse, gold_sha256=checksum,
                       answer_sha256=signature(answer), counts={k:len(v) for k,v in answer.items()},
                       project_start_s=start, keys_sha256=key_hash)
        receipts.append(receipt)
        prior = active
        print(json.dumps(receipt), flush=True)

    with DashboardReader(source, interval=1) as reader, traffic.running():
        path, details = execute(root/"state", traffic, strategy, publish)
    timing = traffic.metrics(receipts)
    with journal(path) as state:
        facts = verify(state, expected_bad, valid_keys, traffic.end, traffic.new, traffic.boundary)
    for item in receipts:
        if digest(root/item["id"]/"gold.duckdb") != item["gold_sha256"]:
            raise ValueError("Published Gold was modified")
    return dict(driver=details, timing=timing, publications=receipts, facts=facts,
                start_s=traffic.start, history_consumed_s=traffic.history_finished,
                final_answer_sha256=receipts[-1]["answer_sha256"])


def run(exp, strategy, profile):
    from baseline import Resources
    from bulk_trial import cpu_usage
    core = core_fingerprint()
    if core != json.loads((exp/"checkpoints.json").read_bytes())["core_sha256"]:
        raise ValueError("Business core changed")
    pointer = ROOT/"data_artifacts/dashboard_current.json"
    before = digest(pointer)
    trial = "P6-mixed-"+uuid4().hex[:12]
    target = exp/"replay_checks"/trial
    target.mkdir(parents=True)
    result = dict(trial_id=trial, strategy=strategy, profile=profile, core_sha256=core,
                  harness_sha256=freeze_harness(target), ranking_eligible=False, radius_hours=48,
                  scope="W3 and W1 dashboard loader, 5/s, shared past-only projection, no browser rendering.")
    try:
        info = audit(exp)
        atomic_json(target/"input_audit.json",info)
        validation = json.loads((exp/"datasets"/HISTORY/"input_validation.json").read_bytes())
        bad = ({r["row"]:r["error"] for r in validation["invalid_records"]} if profile=="overlap"
               else {int(k):v for k,v in info["invalid_after_holdout"].items()})
        traffic = Traffic(exp,info,profile)
        result.update(audit_sha256=digest(target/"input_audit.json"))
        with TemporaryDirectory(dir="/work") as tmp:
            if shutil.disk_usage(tmp).free < 8*1024**3:
                raise RuntimeError("Insufficient free scratch space")
            cpu = cpu_usage()
            with Resources() as resources:
                result.update(serve(exp,Path(tmp),traffic,strategy,bad,validation["valid_keys"]))
            result["container_cpu_s"] = cpu_usage()-cpu
            result["memory_peak_bytes"] = max(row["cgroup_memory_peak"] for row in resources.rows)
            # Keep independent audit material outside scratch, after the timing window.
            for receipt in result["publications"]:
                output = target/(receipt["answer_sha256"]+".json.gz")
                if not output.exists():
                    answer = json.loads((Path(tmp)/receipt["id"]/"answer.json").read_bytes())["answer"]
                    if signature(answer) != receipt["answer_sha256"]:
                        raise ValueError("Gold answer changed before export")
                    with gzip.open(output, "xt", encoding="utf8") as f:
                        json.dump(answer, f, ensure_ascii=False)
        result["facts_sha256"] = result["facts"]["facts_sha256"]
        result["observed_messages"] = result["timing"]["live_send_to_visible_s"]["n"]
        result["receipts"] = len(result["publications"])
        result["status"] = "passed"
    except BaseException as exc:
        result.update(status="failed",error=repr(exc))
        raise
    finally:
        result.update(business_source_unchanged=core_fingerprint()==core,
                      production_pointer_unchanged=digest(pointer)==before)
        if not result["business_source_unchanged"] or not result["production_pointer_unchanged"]:
            result["status"] = "invalid"
        atomic_json(target/"mixed_validation.json",result)
    if result["status"] != "passed":
        raise ValueError("Invalid mixed trial")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("experiment")
    parser.add_argument("--project", nargs=2, type=Path)
    parser.add_argument("--gold-only", action="store_true")
    parser.add_argument("--strategy", choices=("batch","lambda","kappa"))
    parser.add_argument("--profile", choices=("holdout","overlap"))
    args = parser.parse_args()
    exp = current(args.experiment).resolve()
    if args.project:
        materialize(exp,*args.project,gold_only=args.gold_only)
    elif args.strategy and args.profile:
        run(exp,args.strategy,args.profile)
    else:
        parser.error("Missing strategy and profile")
