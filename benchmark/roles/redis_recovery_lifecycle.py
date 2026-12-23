"""Redis replica recovery on a new internal Compose network, no published ports."""
import json
from pathlib import Path
import subprocess
import sys
import time
from uuid import uuid4

from experiment import current, core_fingerprint, digest, freeze_harness
from a2.config import atomic_json
from artifact_io import native_path
from redis_recovery import CUTS, DATASET, verify_boundary
from sql_query_lifecycle import details, image_id, BASE, EXPECTED_BASE


def owned(info,project,service,image):
    labels = info["Config"]["Labels"]
    networks = info["NetworkSettings"]["Networks"]
    if (labels.get("com.docker.compose.project")!=project or labels.get("com.docker.compose.service")!=service
            or info["Image"]!=image or info["HostConfig"].get("PortBindings")
            or list(networks)!=[project+"_default"] or not info["State"]["Running"]):
        raise ValueError("Unexpected Redis service owner, image or network")
    return info["Id"]


def check(stage,report,code,prior,trial,raw):
    if (report["topic"]!=trial or report["raw_sha256"]!=raw or report["stage"]!=stage
            or code!=(75 if stage in ("staged","restart") else 0)):
        raise ValueError("Unexpected Redis phase identity or exit")
    verify_boundary(stage,report["after"])
    if report["before"]!=(prior["after"] if prior else [0,0,0,0]):
        raise ValueError("Lost Redis state across restart or promotion")
    if prior and (prior["wire_sha256"]!=report["wire_sha256"] or
                  (prior["server_run_id"]==report["server_run_id"])!=(stage=="verify")):
        raise ValueError("Unexpected Redis instance or input")
    if stage in ("staged","restart"):
        verify_boundary(stage,report["mirror"])
        if report["fsync"]!=[1,1]:
            raise ValueError("Missing replica durability acknowledgement")
    elif report["fsync"]!=[1,0]:
        raise ValueError("Unexpected promoted node durability acknowledgement")
    if stage=="restart" and report["replayed"]!=512:
        raise ValueError("Unexpected replay count")
    if stage=="promote" and report["inserted"]!=487:
        raise ValueError("Unexpected new deliveries")
    if stage=="verify" and report["journal"]!=prior["journal"]:
        raise ValueError("Journal changed after reopening")


def host(exp):
    trial = "role-p4-"+uuid4().hex
    target = exp/"redis_restart_checks"/trial
    target.mkdir(parents=True)
    cmd = ["docker","compose","-p",trial,"-f","benchmark/roles/compose_redis_recovery.yaml","--profile","workers"]
    pointer = Path(__file__).resolve().parents[2]/"data_artifacts/dashboard_current.json"
    before = digest(pointer)
    raw = exp/"datasets"/DATASET/"raw.parquet"
    source = core_fingerprint()
    if source!=json.loads((exp/"checkpoints.json").read_bytes())["core_sha256"] or image_id(BASE)!=EXPECTED_BASE:
        raise ValueError("Unfrozen business core or worker image")
    image = image_id("redis:7.4.2")
    config = json.loads(subprocess.check_output(cmd+["config","--format","json"]))
    if (not config["networks"]["default"]["internal"] or set(config["services"])!={"primary","replica","worker"}
            or any(s.get("ports") for s in config["services"].values())
            or config["volumes"]["role-work"]["name"]!=trial+"_role-work"):
        raise ValueError("Unsafe Redis recovery fixture")
    report = dict(trial_id=trial,core_sha256=source,raw_sha256=digest(raw),image=image,worker=EXPECTED_BASE,
                  harness=freeze_harness(target),phases={},ranking_eligible=False,
                  scope="W1 Redis List batch 512, AOF always, manual promotion after primary loss. No automatic HA claim.")
    try:
        subprocess.run(cmd+["up","-d","--wait","--wait-timeout","120","primary","replica"],check=True)
        servers = {}
        for name in ("primary","replica"):
            cid = subprocess.check_output(cmd+["ps","-q",name],text=True).strip()
            servers[name] = owned(details(cid),trial,name,image)
        report["servers"] = servers
        prior = None
        for stage in CUTS:
            if stage in ("restart","promote"):
                primary = servers["primary"]
                owned(details(primary),trial,"primary",image)
                owned(details(servers["replica"]),trial,"replica",image)
                started = time.monotonic()
                subprocess.run(["docker","kill","--signal","KILL",primary],check=True)
                if details(primary)["State"]["Running"]:
                    raise RuntimeError("Primary did not exit")
                if stage=="restart":
                    subprocess.run(["docker","start",primary],check=True)
                    while details(primary)["State"]["Health"]["Status"]!="healthy":
                        if time.monotonic()-started>90:
                            raise TimeoutError("Primary failed to restart")
                        time.sleep(1)
                    report["restart_to_healthy_s"] = time.monotonic()-started
            result = subprocess.run(cmd+["run","--no-deps","--rm","-T","worker","python",
                "benchmark/roles/redis_recovery.py","/project/data_artifacts/architecture_benchmark/"+exp.name,
                trial,stage])
            path = target/(stage+".json")
            value = json.loads(path.read_bytes())
            check(stage,value,result.returncode,prior,trial,report["raw_sha256"])
            report["phases"][stage] = dict(value,exit_code=result.returncode,sha256=digest(path))
            prior = value
        report.update(status="passed",verified_messages=1000)
    except BaseException as error:
        report.update(status="failed",error=repr(error))
        raise
    finally:
        with (target/"servers.log").open("wb") as out:
            subprocess.run(cmd+["logs","primary","replica"],stdout=out,stderr=subprocess.STDOUT)
        report["cleanup_exit_code"] = subprocess.run(cmd+["down","-v","--timeout","20"]).returncode
        report.update(production_pointer_unchanged=before==digest(pointer),
                      business_source_unchanged=source==core_fingerprint(),input_unchanged=digest(raw)==report["raw_sha256"])
        if report["cleanup_exit_code"] or not all(v for k,v in report.items() if k.endswith("_unchanged")):
            report["status"]="invalid"
        atomic_json(native_path(target/"redis_recovery_validation.json"),report)
    if report["status"]!="passed":
        raise RuntimeError("Redis probe did not pass")


if __name__=="__main__":
    host(current(sys.argv[1]).resolve())
