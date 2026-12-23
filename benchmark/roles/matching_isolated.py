"""P1 W4 isolated profiling of A2 matching, with a fresh interpreter per mode."""
import argparse
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT/"src"),str(Path(__file__).parent)]
from a2.config import atomic_json
from auxiliary import activate_frozen
from experiment import current, core_fingerprint, digest, freeze_harness

DATASET = "W4-3228-s20261201-frozen-v1"


def plan(queue, dependency, reference):
    jobs = []
    for rep in range(1,6):
        for cache in (("cold","warm") if rep%2 else ("warm","cold")):
            first = "batch" if (rep%2==1)==(cache=="cold") else "stream"
            expected = dict(status="passed",workload=DATASET,reference_sha256=reference,
                            input_rows=3228,repetition=rep,cache_profile=cache,
                            ranking_eligible=False,business_source_unchanged=True,
                            production_pointer_unchanged=True,
                            mode_order=[first,"stream" if first=="batch" else "batch"])
            jobs.append(dict(name=f"matching_{cache}_r{rep}",kind="worker",
                args=["benchmark/roles/matching_isolated.py","@container_experiment",
                      "--cache",cache,"--first",first,"--repetition",str(rep)],
                output=dict(directory="matching_checks",file="isolated_validation.json",expected=expected)))
    return dict(id=queue, requires_queue=dependency+".json", jobs=jobs,
                scope="W4 paired measurements, private interpreter per matching mode, no ranking.")


def inputs(exp):
    import polars as pl
    directory = exp/"datasets"/DATASET
    metadata = json.loads((directory/"manifest.json").read_bytes())
    path = directory/"reference.parquet"
    if (metadata["kind"]!="W4" or not metadata["ready"]
            or metadata["reference_sha256"] != digest(path)):
        raise ValueError("Frozen Silver changed")
    frame = pl.read_parquet(path)
    if (frame.height != 3228 or frame["article_key"].n_unique()!=frame.height or
            frame.filter((pl.col("accident_label")=="accident") & ~pl.col("is_duplicate")).height!=frame.height):
        raise ValueError("Unexpected W4 eligibility")
    return frame, metadata["reference_sha256"]


def child(exp, work, mode, cache):
    import resource
    from dataclasses import asdict
    from a2.projection import canonical_projection, stream_projection
    from config import MatchConfig
    from events.similarity import TextModel, _DENSE_CACHE, _ENCODERS
    activate_frozen(exp)
    catalog, fingerprint = inputs(exp)
    paths = {s:work/"silver"/(s+".parquet") for s in sorted(catalog["source"].unique())}
    config = MatchConfig(radius_hours=24 if mode=="stream" else 48)
    frozen = json.loads((exp/"auxiliary_manifest.json").read_bytes())["matching"]
    if asdict(config) != dict(frozen,radius_hours=config.radius_hours):
        raise ValueError("Matching policy differs from frozen configuration")
    if _DENSE_CACHE or _ENCODERS:
        raise ValueError("Preloaded model in fresh matching interpreter")
    warmup = 0
    if cache=="warm":
        start = time.perf_counter()
        TextModel(["__w4_warmup_without_workload__"],semantic_model=config.semantic_model,
                  cache_dir=config.semantic_cache_dir)
        warmup = time.perf_counter()-start
        if not _ENCODERS or len(_DENSE_CACHE)!=1:
            raise ValueError("Warm-up did not prime a single synthetic embedding")
    before = len(_DENSE_CACHE)
    db = work/(mode+".duckdb")
    start = time.perf_counter()
    cpu = time.process_time()
    if mode=="stream":
        stream_projection(paths,catalog,db,config=config)
    else:
        canonical_projection(paths,db,config=config)
    elapsed = time.perf_counter()-start
    report = dict(mode=mode,cache_profile=cache,reference_sha256=fingerprint,
                  encoder_warmup_s=warmup,duration_s=elapsed,cpu_s=time.process_time()-cpu,
                  rss_peak_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*1024,
                  radius_hours=config.radius_hours,config=asdict(config),output_bytes=db.stat().st_size,
                  throughput=catalog.height/elapsed,vectors_before=before,vectors_after=len(_DENSE_CACHE))
    atomic_json(work/(mode+".json"), report)


def assignments(path, mode):
    import duckdb
    prefix = "canonical_" if mode=="batch" else "provisional_"
    with duckdb.connect(str(path),read_only=True) as db:
        pairs = db.execute(f"""SELECT a.article_key,e.anchor_article_key FROM {prefix}event_articles a
            JOIN {prefix}events e USING(event_id) ORDER BY 1""").fetchall()
        reviews = db.execute(f"""SELECT article_key FROM {prefix}match_reviews
            WHERE status='pending' ORDER BY 1""").fetchall()
    return dict(sorted(pairs+[(k,None) for k, in reviews]))


def run(exp, order, cache, repetition):
    import polars as pl
    from baseline import Resources, validate_outputs
    core = core_fingerprint()
    if core != json.loads((exp/"checkpoints.json").read_bytes())["core_sha256"]:
        raise ValueError("Source changed")
    pointer = ROOT/"data_artifacts/dashboard_current.json"
    before = digest(pointer)
    name = "W4-isolated-"+uuid4().hex[:12]
    target = exp/"matching_checks"/name
    target.mkdir(parents=True)
    result = dict(trial_id=name, workload=DATASET, core_sha256=core,
                  harness_sha256=freeze_harness(target), cache_profile=cache, repetition=repetition,
                  mode_order=order, modes={}, ranking_eligible=False,
                  scope="Independent process per mode. Different production matching policies. No broker, UI or OS cache purge.")
    try:
        frame, result["reference_sha256"] = inputs(exp)
        result["input_rows"] = frame.height
        with TemporaryDirectory(dir="/work") as tmp:
            work = Path(tmp)
            (work/"silver").mkdir()
            for s in frame["source"].unique():
                frame.filter(pl.col("source")==s).write_parquet(work/"silver"/(s+".parquet"))
            for mode in order:
                start = time.perf_counter()
                with Resources() as resources:
                    subprocess.run([sys.executable,str(Path(__file__).resolve()),str(exp),
                                    "--child",mode,tmp,"--cache",cache],check=True)
                wall = time.perf_counter()-start
                report = json.loads((work/(mode+".json")).read_bytes())
                if report["reference_sha256"] != result["reference_sha256"]:
                    raise ValueError("W4 identity changed")
                report["worker_wall_s"] = wall
                report["setup_and_exit_s"] = wall-report["duration_s"]-report["encoder_warmup_s"]
                atomic_json(target/(mode+"_resources.json"),resources.rows)
                result["modes"][mode] = report
            result["correctness"] = validate_outputs(frame,frame["article_key"].to_list(),
                                                       work/"batch.duckdb",work/"stream.duckdb")
            mappings = {}
            for mode in order:
                mapping = assignments(work/(mode+".duckdb"),mode)
                if set(mapping)!=set(frame["article_key"]):
                    raise ValueError("Incomplete matching evidence")
                path = target/(mode+"_assignments.json")
                atomic_json(path,mapping)
                result["modes"][mode]["assignments_sha256"] = digest(path)
                mappings[mode] = mapping
            result["different_assignment_or_anchor"] = sum(
                mappings["batch"][k]!=v for k,v in mappings["stream"].items())
        result["status"] = "passed"
    except BaseException as exc:
        result.update(status="failed",error=repr(exc))
        raise
    finally:
        result.update(business_source_unchanged=core_fingerprint()==core,
                      production_pointer_unchanged=digest(pointer)==before)
        if not result["business_source_unchanged"] or not result["production_pointer_unchanged"]:
            result["status"]="invalid"
        atomic_json(target/"isolated_validation.json",result)
    if result["status"]!="passed":
        raise ValueError("W4 isolation failed")


if __name__=="__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("experiment")
    parser.add_argument("--cache",choices=("cold","warm"),required=True)
    parser.add_argument("--first",choices=("stream","batch"))
    parser.add_argument("--repetition",type=int)
    parser.add_argument("--child",nargs=2)
    args = parser.parse_args()
    exp = current(args.experiment).resolve()
    if args.child:
        child(exp,Path(args.child[1]),args.child[0],args.cache)
    elif args.first and args.repetition:
        run(exp,[args.first,"batch" if args.first=="stream" else "stream"],args.cache,args.repetition)
    else:
        parser.error("Missing mode order and repetition")
