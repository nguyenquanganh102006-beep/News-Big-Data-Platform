"""Five paired W3 graph trials, each in a new private Compose project."""
import json
from pathlib import Path
from statistics import median
import subprocess
import sys
from time import perf_counter
from uuid import uuid4

from experiment import current, core_fingerprint, digest
from a2.config import atomic_json
from artifact_io import native_path
from broker_report import paired
from broker_timing import quantiles
from graph_series import ORIGIN, SQL, sequence
from sql_query_lifecycle import BASE, EXPECTED_BASE, image_id


def schedule():
    for rep in range(1,6):
        for backend in (("duckdb","neo4j") if rep%2 else ("neo4j","duckdb")):
            yield rep,backend


def summarize(trials):
    reference = None
    values = {key:{"duckdb":[],"neo4j":[]} for key in [*SQL,"pack"]}
    if len(trials)!=10:
        raise ValueError("Five complete pairs required")
    for (rep,backend),row in zip(schedule(),trials):
        if (row["rep"],row["backend"])!=(rep,backend) or row["origin"]!=ORIGIN:
            raise ValueError("Incorrect trial pairing")
        identity = [row[k] for k in ("source_sha256","dataset_sha256","core_sha256","rows","answers")]
        if reference is None:
            reference = identity
        if identity!=reference or set(row["answers"])!=set(SQL):
            raise ValueError("Relationship answers or source differ")
        if backend=="neo4j" and row["validation"]["status"]!="passed":
            raise ValueError("Graph validation missing")
        samples = [row["first"],*row["warm"]]
        if len(samples)!=21:
            raise ValueError("Missing query pack")
        for i,(item,names) in enumerate(zip(samples,sequence(rep))):
            if item["index"]!=i or item["order"]!=names or set(item["seconds"])!=set(SQL):
                raise ValueError("Unexpected query sequence")
            quantiles(item["seconds"].values())
        for key,groups in values.items():
            def duration(item):
                return sum(item["seconds"].values()) if key=="pack" else item["seconds"][key]
            groups[backend].append(dict(first_s=duration(row["first"]),
                                         warm_s=quantiles(map(duration,row["warm"]))))
    for groups in values.values():
        left,right = [[v["warm_s"]["p95"] for v in groups[key]] for key in ("neo4j","duckdb")]
        groups["neo4j_minus_duckdb_p95_s"] = paired([a-b for a,b in zip(left,right)])
        groups["median_p95_s"] = dict(neo4j=median(left),duckdb=median(right))
    return values


def run(exp):
    core = core_fingerprint()
    pointer = Path(__file__).resolve().parents[2]/"data_artifacts/dashboard_current.json"
    source = exp/"runs"/ORIGIN/"canonical.duckdb"
    before = digest(pointer),digest(source)
    if core!=json.loads((exp/"checkpoints.json").read_bytes())["core_sha256"] or image_id(BASE)!=EXPECTED_BASE:
        raise ValueError("Unexpected worker or business core")
    token = uuid4().hex
    target = exp/"graph_series"/token
    target.mkdir(parents=True)
    trials = []
    report = dict(core_sha256=core,token=token,worker=EXPECTED_BASE,neo4j=image_id("neo4j:5.26.0-community"),
                  runs=[],ranking_eligible=False,scope="W3 client fetch, embedded SQL vs Neo4j transactional HTTP. "
                  "First query pack follows setup, OS caches retained. Pack sums four client calls, excludes checks. "
                  "External server startup, graph import and SQL normalization separate. No Bolt or HA inference.")
    try:
        for rep,backend in schedule():
            name = f"{backend}_{rep}"
            project = f"role-graph-{token}-{backend}-{rep}"
            cmd = ["docker","compose","-p",project,"-f","benchmark/roles/compose_graph_series.yaml",
                   "--profile","workers","--profile","neo4j"]
            cfg = json.loads(subprocess.check_output(cmd+["config","--format","json"]))
            budget = {k:(v["cpus"],int(v["mem_limit"])) for k,v in cfg["services"].items()}
            if (not cfg["networks"]["default"]["internal"] or any(v.get("ports") for v in cfg["services"].values())
                    or any(v["name"]!=project+"_"+k for k,v in cfg["volumes"].items())
                    or budget!={"worker":(2,5*2**30),"neo4j-worker":(1,3584*2**20),"serving-neo4j":(1,1536*2**20)}):
                raise ValueError("Unexpected graph isolation")
            info = dict(name=name,server_start_s=0)
            report["runs"].append(info)
            try:
                service = "worker"
                if backend=="neo4j":
                    start = perf_counter()
                    subprocess.run(cmd+["up","-d","--wait","--wait-timeout","330","serving-neo4j"],check=True)
                    info["server_start_s"] = perf_counter()-start
                    service = "neo4j-worker"
                with (target/(name+".log")).open("xb") as out:
                    subprocess.run(cmd+["run","--rm","--no-deps","-T",service,"python",
                        "benchmark/roles/graph_series.py","/project/data_artifacts/architecture_benchmark/"+exp.name,
                        token,backend,str(rep)],check=True,stdout=out,stderr=subprocess.STDOUT)
                path = target/(name+".json")
                info["sha256"] = digest(path)
                row = json.loads(path.read_bytes())
                if row["source_sha256"]!=before[1] or row["core_sha256"]!=core:
                    raise ValueError("Worker input differs")
                trials.append(row)
            finally:
                info["cleanup_exit_code"] = subprocess.run(cmd+["down","-v","--timeout","30"]).returncode
            if info["cleanup_exit_code"]:
                raise RuntimeError("Graph cleanup failed")
        report.update(metrics=summarize(trials),status="passed",identical=True,pairs=5,query_calls=840)
    except BaseException as exc:
        report.update(status="failed",error=repr(exc))
        raise
    finally:
        report.update(production_pointer_unchanged=digest(pointer)==before[0],fixture_unchanged=digest(source)==before[1],
                      business_source_unchanged=core_fingerprint()==core)
        if not all(v for k,v in report.items() if k.endswith("_unchanged")):
            report["status"]="invalid"
        atomic_json(native_path(target/"graph_series_validation.json"),report)
    if report["status"]!="passed":
        raise RuntimeError("Graph evidence invalidated")


if __name__=="__main__":
    run(current(sys.argv[1]).resolve())
