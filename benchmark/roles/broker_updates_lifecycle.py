"""Run each broker in a new, unexposed Compose project and verify W5 evidence."""
import json
from pathlib import Path
import re
import subprocess
import sys
from uuid import uuid4
from zipfile import ZipFile

from broker_series import BASE, EXPECTED_BASE, SERVERS, image_id
from broker_updates import BACKENDS, validate
from experiment import current, core_fingerprint, digest
from a2.config import atomic_json
from artifact_io import native_path


def verify(exp, row, backend, core):
    trial = row["trial_id"]
    if (not re.fullmatch("P0-updates-polars-[0-9]{6}-[0-9a-f]{6}",trial)
            or row["backend"] != backend or row["core_sha256"] != core):
        raise ValueError("Wrong broker proof")
    proof = exp/"update_checks"/trial/"update_validation.json"
    archive = exp/"exports"/(trial+".evidence.zip")
    if digest(proof) != row["proof_sha256"] or digest(archive) != row["archive_sha256"]:
        raise ValueError("Changed W5 evidence")
    with ZipFile(archive) as z:
        if z.read("update_validation.json") != proof.read_bytes():
            raise ValueError("W5 export differs")
        messages = json.loads(z.read("synthetic_messages.json"))
    if (len(messages) != 5 or any(m["bronze_reference"] != "synthetic-W5/"+trial for m in messages)
            or validate(json.loads(proof.read_bytes()), core) != row["cases"]):
        raise ValueError("Stale W5 evidence")
    return [m["article"] for m in messages], row["cases"]


def run(exp):
    core = core_fingerprint()
    pointer = Path(__file__).resolve().parents[2]/"data_artifacts/dashboard_current.json"
    before = digest(pointer)
    if core != json.loads((exp/"checkpoints.json").read_bytes())["core_sha256"] or image_id(BASE) != EXPECTED_BASE:
        raise ValueError("Worker or business core changed")
    token = uuid4().hex
    target = exp/"broker_updates"/token
    target.mkdir(parents=True)
    report = dict(core_sha256=core, worker=EXPECTED_BASE, trials={}, cleanup={}, ranking_eligible=False,
                  scope="W5 synthetic updates. Redis replay uses captured producer input. No crash or timing claim.")
    reference = None
    try:
        for backend in BACKENDS:
            project = "role-update-"+token+"-"+backend
            cmd = ["docker","compose","-p",project,"-f","benchmark/roles/compose_broker_updates.yaml",
                   "--profile","workers"]
            cfg = json.loads(subprocess.check_output(cmd+["config","--format","json"]))
            server = "p4-log" if backend == "kafka" else "p4-list"
            if (not cfg["networks"]["default"]["internal"] or any(v.get("ports") for v in cfg["services"].values())
                    or any(v["name"] != project+"_"+k for k,v in cfg["volumes"].items())
                    or cfg["services"][server]["image"] != SERVERS[server]):
                raise ValueError("Unexpected broker isolation")
            try:
                subprocess.run(cmd+["up","-d","--wait","--wait-timeout","180",server],check=True)
                with (target/(backend+".log")).open("xb") as out:
                    subprocess.run(cmd+["run","--rm","--no-deps","-T","worker","python",
                        "benchmark/roles/broker_updates.py","/project/data_artifacts/architecture_benchmark/"+exp.name,
                        token,backend],check=True,stdout=out,stderr=subprocess.STDOUT)
                path = target/(backend+".json")
                row = json.loads(path.read_bytes())
                observed = verify(exp,row,backend,core)
                if reference is not None and observed != reference:
                    raise ValueError("Broker updates differ")
                reference = observed
                report["trials"][backend] = dict(id=row["trial_id"],proof_sha256=digest(path),
                                                broker_image=image_id(SERVERS[server]))
            finally:
                report["cleanup"][backend] = subprocess.run(cmd+["down","-v","--timeout","25"]).returncode
            if report["cleanup"][backend]:
                raise RuntimeError("Isolated broker cleanup failed")
        if len({row["id"] for row in report["trials"].values()}) != len(BACKENDS):
            raise ValueError("Reused trial")
        report.update(status="passed", identical=True, brokers=len(BACKENDS), cases=len(reference[1]))
    except BaseException as exc:
        report.update(status="failed", error=repr(exc))
        raise
    finally:
        report.update(production_pointer_unchanged=digest(pointer)==before, business_source_unchanged=core_fingerprint()==core)
        if not report["production_pointer_unchanged"] or not report["business_source_unchanged"]:
            report["status"]="invalid"
        atomic_json(native_path(target/"broker_updates_validation.json"),report)
    if report["status"] != "passed":
        raise RuntimeError("W5 preservation checks failed")


if __name__ == "__main__":
    run(current(sys.argv[1]).resolve())
