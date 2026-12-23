"""W4 functional controls for radius versus matching mode. No speed ranking."""
from dataclasses import asdict
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from uuid import uuid4

from matching_isolated import DATASET, ROOT, assignments, inputs
from matching_report import differences
from auxiliary import activate_frozen
from experiment import core_fingerprint, current, digest, freeze_harness
from a2.config import atomic_json


def plan(queue, dependency, reference):
    expected = dict(workload=DATASET, reference_sha256=reference, ranking_eligible=False,
                    business_source_unchanged=True, production_pointer_unchanged=True,
                    input_rows=3228, comparisons=4)
    return dict(id=queue, requires_queue=dependency+".json",
                scope="W4 crossed 24/48 hour controls. Functional assignments only.",
                jobs=[dict(name="matching_windows", kind="worker",
                           args=["benchmark/roles/matching_windows.py", "@container_experiment"],
                           output=dict(directory="matching_checks", file="windows_validation.json",
                                       expected=expected))])


def contrast(maps, counts, keys):
    edges = {
        "batch_radius": ("batch24", "batch48"),
        "stream_radius": ("stream24", "stream48"),
        "mode_at_24h": ("batch24", "stream24"),
        "mode_at_48h": ("batch48", "stream48"),
    }
    results = {}
    for name, (left, right) in edges.items():
        diff = differences(dict(batch=maps[left], stream=maps[right]),
                           dict(batch=counts[left], stream=counts[right]), keys)
        # The shared comparison routine labels its operands batch and stream.
        for group in ("articles", "same_event_pairs"):
            diff[group] = {k.replace("batch_only", "left_only").replace("stream_only", "right_only"):v
                           for k,v in diff[group].items()}
        results[name] = dict(left=left, right=right, **diff)
    return results


def run(exp):
    import polars as pl
    from a2.projection import canonical_projection, stream_projection
    from baseline import validate_outputs
    from config import MatchConfig

    core = core_fingerprint()
    pointer = ROOT/"data_artifacts/dashboard_current.json"
    before = digest(pointer)
    frame, reference = inputs(exp)
    previous = exp/"p1_w4_isolated_n5_v1_report.json"
    prior = json.loads(previous.read_bytes())
    receipt = json.loads((exp/"p1_w4_report_v1.json").read_bytes())["steps"]["w4_report"]
    if (receipt["status"]!="passed" or digest(previous)!=receipt["evidence"]["sha256"]
            or prior["status"]!="passed" or prior["core_sha256"]!=core
            or prior["reference_sha256"]!=reference or len(prior["trials"])!=10):
        raise ValueError("Unverified W4 controls")
    first = prior["trials"][0]
    home = (exp/"matching_checks"/first["id"]).resolve()
    if home.parent!=exp/"matching_checks" or digest(home/"isolated_validation.json")!=first["sha256"]:
        raise ValueError("Changed W4 control trial")
    maps, counts, proofs = {}, {}, {}
    for mode, radius in (("batch",48), ("stream",24)):
        key = mode+str(radius)
        path = home/(mode+"_assignments.json")
        if digest(path)!=prior["assignments_sha256"][mode]:
            raise ValueError("Changed W4 assignment")
        maps[key] = json.loads(path.read_bytes())
        counts[key] = prior["counts"][mode]
        proofs[key] = digest(path)

    target = exp/"matching_checks"/("W4-windows-"+uuid4().hex[:12])
    target.mkdir(parents=True)
    result = dict(trial_id=target.name, workload=DATASET, core_sha256=core,
                  input_rows=frame.height, reference_sha256=reference, ranking_eligible=False,
                  harness_sha256=freeze_harness(target), controls_sha256=digest(previous),
                  scope="One additional run per missing cell. No timing or labeled accuracy inference.")
    try:
        activate_frozen(exp)
        policy = json.loads((exp/"auxiliary_manifest.json").read_bytes())["matching"]
        with TemporaryDirectory(dir="/work") as folder:
            work = Path(folder)
            paths = {}
            for source in sorted(frame["source"].unique()):
                paths[source] = work/(source+".parquet")
                frame.filter(pl.col("source")==source).write_parquet(paths[source])
            for mode, radius in (("batch",24), ("stream",48)):
                config = MatchConfig(radius_hours=radius)
                if asdict(config)!=dict(policy, radius_hours=radius):
                    raise ValueError("W4 policy changed")
                db = work/(mode+".duckdb")
                if mode=="batch":
                    canonical_projection(paths,db,config=config)
                else:
                    stream_projection(paths,frame,db,config=config)
                key = mode+str(radius)
                maps[key] = assignments(db,mode)
                path = target/(key+"_assignments.json")
                atomic_json(path,maps[key])
                proofs[key] = digest(path)
            check = validate_outputs(frame,frame["article_key"].to_list(),
                                     work/"batch.duckdb",work/"stream.duckdb")
            counts.update(batch24=check["counts"]["batch"],stream48=check["counts"]["stream"])
        edges = contrast(maps,counts,set(frame["article_key"]))
        result.update(status="passed", counts=counts, assignments_sha256=proofs,
                      contrasts=edges, comparisons=len(edges))
    except Exception as exc:
        result.update(status="failed", error=repr(exc))
        raise
    finally:
        result.update(business_source_unchanged=core_fingerprint()==core,
                      production_pointer_unchanged=digest(pointer)==before)
        if not result["business_source_unchanged"] or not result["production_pointer_unchanged"]:
            result["status"]="invalid"
        atomic_json(target/"windows_validation.json",result)
    if result["status"]!="passed":
        raise ValueError("Invalid W4 control result")


if __name__=="__main__":
    run(current(sys.argv[1]).resolve())
