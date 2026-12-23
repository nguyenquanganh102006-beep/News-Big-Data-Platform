"""P1 finalists. Interleaved W3 on the original A2 single-node Kafka budget."""
import json
from pathlib import Path
import shutil
import subprocess
import sys
import time
from uuid import uuid4

from experiment import current, core_fingerprint, digest
from a2.config import atomic_json
from sql_query_lifecycle import BASE, EXPECTED_BASE, details, image_id

DATASET = "W3-238106-s20261201-frozen-v1"
SERVER = "news-role-benchmark-kafka-1"
SERVICE_IMAGE = "apache/kafka:3.9.1"
RESERVE = max(8*1024**3,238106*65536)
HERE = Path(__file__).resolve().parent
FILES = ("full_history_series.py","compose.yaml","bulk_trial.py","validate_worker.py",
         "processors/spark.py","processors/partition.py","artifact_io.py","auxiliary.py")


def schedule(queue=None):
    # Restart the complete paired series after the v1 Spark scheduler OOM.
    # Exercise the repaired adapter first, still alternating order every round.
    spark_first = queue == "p1_full_history_v2"
    for rep in range(1,6):
        for engine in (("polars","spark") if bool(rep%2)!=spark_first else ("spark","polars")):
            yield f"w3_{engine}_r{rep}",engine,rep


def plan(queue, dependency, screen, manifest, kafka_image):
    if (manifest["id"]!=DATASET or manifest["rows"]!=238106 or manifest["valid_input_rows"]!=237868
            or manifest["expected_invalid_rows"]!=238 or not manifest["ready"]):
        raise ValueError("Unexpected full-history manifest")
    if screen["trial_count"]!=150 or screen["ranking_eligible"] is not False:
        raise ValueError("Expected both processor campaigns")
    jobs = []
    for name,engine,rep in schedule(queue):
        expected = dict(status="passed",candidate=engine,repetition=rep,cache_profile="cold",
                        workload=DATASET,dataset_sha256=manifest["raw_sha256"],input_rows=238106,
                        kafka_committed=238106,replay_unchanged=True,expected_quarantine=238,
                        manual_review_overrides=True,network_enrichment=False,
                        business_source_unchanged=True,production_pointer_unchanged=True)
        jobs.append(dict(name=name,kind="host",args=["benchmark/roles/full_history_series.py",
                    "@host_experiment",queue,name],output=dict(directory="runs",file="result.json",expected=expected)))
        jobs.append(dict(name=name+"_check",kind="worker",hydrate="@parent:"+name,
                    args=["benchmark/roles/validate_worker.py","@trial:"+name],
                    output=dict(parent_step=name,file="worker_validation.json",expected={"passed":True})))
    return dict(id=queue,requires_queue=dependency+".json",jobs=jobs,kafka_image=kafka_image,
                hashes={f:digest(HERE/f) for f in FILES},source_sha256=screen["core_sha256"],
                protocol_sha256=screen["protocol_sha256"],minimum_host_free_bytes=RESERVE,
                scope="Full W3 through Kafka, journal, Silver, both Gold paths, dashboard and offset replay. Cold only.")


def check_server(info, image):
    labels = info["Config"]["Labels"]
    config = info["HostConfig"]
    if (info["Name"]!="/"+SERVER or info["Image"]!=image or info["Config"]["Image"]!=SERVICE_IMAGE
            or labels.get("com.docker.compose.project")!="news-role-benchmark"
            or labels.get("com.docker.compose.service")!="kafka"
            or config["NanoCpus"]!=10**9 or config["Memory"]!=768*1024**2
            or config["PortBindings"]!={"39092/tcp":[{"HostIp":"127.0.0.1","HostPort":"39092"}]}):
        raise ValueError("Unexpected broker identity or resource limits")


def preflight(exp, spec):
    if (core_fingerprint()!=spec["source_sha256"] or image_id(BASE)!=EXPECTED_BASE
            or image_id(SERVICE_IMAGE)!=spec["kafka_image"]
            or digest(exp/"comparison_protocol_v1.json")!=spec["protocol_sha256"]
            or any(digest(HERE/f)!=spec["hashes"][f] for f in FILES)):
        raise ValueError("W3 experiment changed")
    free = shutil.disk_usage(exp).free
    if free < max(RESERVE,spec["minimum_host_free_bytes"]):
        raise OSError(f"Insufficient W3 disk space: {free} bytes free")
    active = subprocess.check_output(["docker","ps","--filter","label=com.docker.compose.project=news-role-benchmark",
                                      "--format","{{.Names}}"],text=True).strip()
    if active:
        raise RuntimeError("Another measured service is live: "+active)
    info = details(SERVER)
    check_server(info,spec["kafka_image"])
    if info["State"]["Status"]!="exited":
        raise RuntimeError("Expected the stopped benchmark Kafka container")
    return info["Id"],free


def run(exp,queue,name):
    if not queue.startswith("p1_full_history_") or not queue.replace("_","").isalnum():
        raise ValueError("Unexpected queue")
    jobs = {k:(engine,rep) for k,engine,rep in schedule(queue)}
    engine,rep = jobs[name]
    state = json.loads((exp/(queue+".json")).read_bytes())
    path = exp/(queue+"_plan.json")
    if digest(path)!=state["plan_sha256"] or state["phase"]!=name:
        raise ValueError("W3 queue is not at this step")
    spec = json.loads(path.read_bytes())
    server,free = preflight(exp,spec)
    trial = exp/(queue+"_"+name+"_"+uuid4().hex[:10]+".json")
    record = dict(step=name,server=server,free_before=free,worker_image=EXPECTED_BASE,
                  broker_image=spec["kafka_image"],phase="starting")
    atomic_json(trial,record)
    started = time.perf_counter()
    subprocess.run(["docker","start",server],check=True)
    try:
        while True:
            info = details(server)
            check_server(info,spec["kafka_image"])
            if not info["State"]["Running"] or time.perf_counter()-started>180:
                raise RuntimeError("Benchmark Kafka failed to become healthy")
            if info["State"]["Health"]["Status"]=="healthy":
                break
            time.sleep(2)
        record.update(phase="measuring",broker_start_s=time.perf_counter()-started,
                      started_at=info["State"]["StartedAt"])
        atomic_json(trial,record)
        command = ["docker","compose","-f","benchmark/roles/compose.yaml","--profile","workers",
                   "run","-T","--rm","--no-deps","--name","news-role-benchmark-worker-q-"+name+"-"+uuid4().hex[:8],
                   "worker","python","benchmark/roles/bulk_trial.py","--experiment",
                   "/project/data_artifacts/architecture_benchmark/"+exp.name,"--dataset",DATASET,
                   "--processor",engine,"--repetition",str(rep),"--cache-profile","cold"]
        subprocess.run(command,check=True)
        record["phase"]="measured"
    except BaseException as error:
        record.update(phase="failed",error=repr(error))
        raise
    finally:
        last = details(server)
        if last["State"]["Running"]:
            if record.get("started_at",last["State"]["StartedAt"])!=last["State"]["StartedAt"]:
                raise RuntimeError("Kafka owner changed")
            subprocess.run(["docker","stop","--timeout","20",server],check=True)
        record["stopped"] = not details(server)["State"]["Running"]
        atomic_json(trial,record)
        if not record["stopped"] or not last["State"]["Running"]:
            raise RuntimeError("Unexpected Kafka lifecycle")


if __name__=="__main__":
    run(current(sys.argv[1]).resolve(),*sys.argv[2:])
