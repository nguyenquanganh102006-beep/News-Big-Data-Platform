"""P3 W5, process-loss checks on identical DuckDB and PostgreSQL W3 dashboard facts."""
import json
from pathlib import Path
import subprocess
import sys
from uuid import uuid4

from experiment import current,core_fingerprint,digest
from a2.config import atomic_json
from artifact_io import native_path
from sql_atomicity import FAILURES,ORIGIN
from sql_query_lifecycle import BASE,EXPECTED_BASE,image_id


def validate(data):
    states = {}
    for backend in ("duckdb","postgresql"):
        d = data[backend]
        if d["backend"]!=backend or d["baseline"]["revision"]!=0:
            raise ValueError("Wrong initial state")
        phases = d["phases"]
        if set(phases)!=set(FAILURES)|{"correct","retract"}:
            raise ValueError("Incomplete SQL fault sequence")
        for stage in FAILURES:
            marker = phases[stage]["marker"]
            if (marker["stage"]!=stage or marker["backend"]!=backend or phases[stage]["exit_code"]!=75
                    or (stage!="committed" and marker["concurrent"]!=d["baseline"])):
                raise ValueError("Unexpected reader visibility before process loss")
        observations = [phases[stage]["observed"] for stage in (*FAILURES,"correct","retract")]
        if (observations[:3]!=[d["baseline"]]*3 or observations[-1]!=dict(d["baseline"],revision=3)
                or [v["revision"] for v in observations[3:]]!=[1,2,3]
                or len({v["content_sha256"] for v in observations})!=3):
            raise ValueError("Unexpected SQL transaction result")
        states[backend] = (d["key"],d["source_database_sha256"],d["preparation"]["rows"],observations)
    if states["duckdb"]!=states["postgresql"]:
        raise ValueError("Dashboard facts differ across SQL stores")


def host(exp):
    token = uuid4().hex
    project = "role-w5-"+token
    target = exp/"sql_crash_checks"/token
    target.mkdir(parents=True)
    core = core_fingerprint()
    pointer = Path(__file__).resolve().parents[2]/"data_artifacts/dashboard_current.json"
    db = exp/"runs"/ORIGIN/"canonical.duckdb"
    before,original = digest(pointer),digest(db)
    if core!=json.loads((exp/"checkpoints.json").read_bytes())["core_sha256"] or image_id(BASE)!=EXPECTED_BASE:
        raise ValueError("Unexpected worker or business core")
    cmd = ["docker","compose","-p",project,"-f","benchmark/roles/compose_sql_atomicity.yaml",
           "--profile","serving","--profile","queries","--profile","workers"]
    cfg = json.loads(subprocess.check_output(cmd+["config","--format","json"]))
    budget = {k:(s["cpus"],int(s["mem_limit"])) for k,s in cfg["services"].items()}
    if (not cfg["networks"]["default"]["internal"] or any(s.get("ports") for s in cfg["services"].values())
            or any(v["name"]!=project+"_"+key for key,v in cfg["volumes"].items())
            or budget!={"worker":(2,5*1024**3),"postgres-query-worker":(1,4*1024**3),"serving-postgres":(1,1024**3)}):
        raise ValueError("Unexpected SQL isolation or resource profile")
    report = dict(core_sha256=core,trial_id=token,origin_trial=ORIGIN,source_database_sha256=original,
                  worker=EXPECTED_BASE,postgres=image_id("postgres:16.6-bookworm"),proofs={},ranking_eligible=False,
                  scope="W3 normalized dashboard tables with W5 synthetic transactions. Client process exit only.")
    data = {}
    try:
        for backend,service in (("duckdb","worker"),("postgresql","postgres-query-worker")):
            if backend=="postgresql":
                subprocess.run(cmd+["up","-d","--wait","--wait-timeout","120","serving-postgres"],check=True)
            with (target/(backend+".log")).open("xb") as out:
                subprocess.run(cmd+["run","--rm","--no-deps","-T",service,"python","benchmark/roles/sql_atomicity.py",
                    "/project/data_artifacts/architecture_benchmark/"+exp.name,token,backend],
                    check=True,stdout=out,stderr=subprocess.STDOUT)
            path = target/(backend+".json")
            data[backend] = json.loads(path.read_bytes())
            if data[backend]["source_database_sha256"]!=original or data[backend]["core_sha256"]!=core:
                raise ValueError("Source changed during SQL test")
            report["proofs"][backend] = digest(path)
        validate(data)
        report.update(status="passed",identical=True,crashes=8)
    except BaseException as exc:
        report.update(status="failed",error=repr(exc))
        raise
    finally:
        report["cleanup_exit_code"] = subprocess.run(cmd+["down","-v","--timeout","25"]).returncode
        report.update(production_pointer_unchanged=digest(pointer)==before,fixture_unchanged=digest(db)==original,
                      business_source_unchanged=core_fingerprint()==core)
        if report["cleanup_exit_code"] or not all(v for k,v in report.items() if k.endswith("_unchanged")):
            report["status"]="invalid"
        atomic_json(native_path(target/"sql_atomicity_validation.json"),report)
    if report["status"]!="passed":
        raise RuntimeError("SQL fault test did not pass")


if __name__=="__main__":
    host(current(sys.argv[1]).resolve())
