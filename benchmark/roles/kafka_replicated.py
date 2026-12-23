"""W1 RF3/min-ISR2 loss of the partition leader and recovery of its log."""
import base64
from contextlib import closing
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
from uuid import uuid4

from experiment import current, digest, core_fingerprint, freeze_harness
from a2.config import atomic_json
from artifact_io import native_path
from redis_recovery import DATASET

NODES = {1,2,3}
STAGES = ("seed","degraded","restored")


def partition_ready(part, expected):
    return (part["error_code"]==0 and part["partition"]==0 and part["leader"] in expected
            and set(part["replicas"])==NODES and set(part["isr"])==expected)


def synced(admin,topic,expected):
    deadline = time.monotonic()+120
    while time.monotonic()<deadline:
        descriptions = admin.describe_topics([topic])
        if len(descriptions)==1 and descriptions[0]["topic"]==topic:
            partitions = descriptions[0]["partitions"]
            if len(partitions)==1 and partition_ready(partitions[0],expected):
                return partitions[0]
        time.sleep(1)
    raise TimeoutError("Partition failed to reach the expected ISR")


def broker_partition(client, topic, expected):
    # After leader loss the admin constructor may try to connect to the dead
    # controller. A metadata request to any surviving broker contains the ISR.
    client.set_topics([topic])
    deadline = time.monotonic()+120
    while time.monotonic()<deadline:
        update = client.cluster.request_update()
        client.poll(timeout_ms=5000, future=update)
        if update.succeeded():
            partitions = client.cluster._partitions.get(topic,{})
            if set(partitions)=={0}:
                p = partitions[0]
                row = dict(error_code=p.error, partition=p.partition, leader=p.leader,
                           replicas=p.replicas, isr=p.isr)
                if p.topic==topic and partition_ready(row,expected):
                    return row
        time.sleep(1)
    raise TimeoutError("Surviving brokers did not report the expected ISR")


def worker(exp,topic,stage):
    from kafka.client_async import KafkaClient
    import kafka_recovery as api
    from kafka.admin import KafkaAdminClient,NewTopic
    from redis_broker_probe import raw_messages,journal_signature,kafka_control
    from a2.bulk_state import BulkState
    if stage not in STAGES or not re.fullmatch("role-p4-[a-f0-9]{32}",topic):
        raise ValueError("Unexpected RF3 trial")
    home = exp/"kafka_rf3_checks"/topic
    work = Path("/work")/topic
    dataset = exp/"datasets"/DATASET
    meta = json.loads((dataset/"manifest.json").read_bytes())
    if digest(dataset/"raw.parquet")!=meta["raw_sha256"]:
        raise ValueError("W1 input changed")
    messages = raw_messages(dataset,meta)
    expected = NODES
    if stage=="degraded":
        lost = json.loads((home/"seed.json").read_bytes())["partition"]["leader"]
        expected = NODES-{lost}
    api.SERVER = [f"k{i}:9092" for i in sorted(expected)]
    result = dict(stage=stage,topic=topic,raw_sha256=meta["raw_sha256"],
                  wire_sha256=sha256(b"".join(sha256(m).digest() for m in messages)).hexdigest())
    if stage=="seed":
        with closing(KafkaAdminClient(bootstrap_servers=api.SERVER)) as admin:
            work.mkdir()
            admin.create_topics([NewTopic(topic,1,3,topic_configs={"min.insync.replicas":"2"})])
            result["control"] = kafka_control(exp,work,core_fingerprint(),meta,messages)
            result["partition"] = synced(admin,topic,expected)
    else:
        with closing(KafkaClient(bootstrap_servers=api.SERVER)) as client:
            result["partition"] = broker_partition(client,topic,expected)
    if stage!="restored":
        start,end = (0,513) if stage=="seed" else (513,1000)
        with closing(api.publisher()) as producer:
            futures = [producer.send(topic,payload,partition=0) for payload in messages[start:end]]
            if [f.get(timeout=90).offset for f in futures]!=list(range(start,end)):
                raise ValueError("Unexpected producer offsets")
        result["writes"] = end-start
    reader,tp = api.consumer(topic)
    with closing(reader),closing(BulkState(work/"journal.duckdb")) as state:
        result["before"] = reader.committed(tp)
        if result["before"]!={"seed":None,"degraded":1,"restored":1000}[stage]:
            raise ValueError("Lost or advanced consumer offset")
        if stage=="seed":
            if state.ingest(api.read_batch(reader,tp,0,messages[:1]))["inserted"]!=1:
                raise ValueError("Missing first row")
            reader.commit()
            if state.ingest(api.read_batch(reader,tp,1,messages[1:513]))["inserted"]!=512:
                raise ValueError("Missing committed journal rows")
        elif stage=="degraded":
            result["replayed"] = state.ingest(api.read_batch(reader,tp,1,messages[1:513]))["replayed"]
            result["inserted"] = state.ingest(api.read_batch(reader,tp,513,messages[513:]))["inserted"]
            if (result["replayed"],result["inserted"])!=(512,487):
                raise ValueError("Journal did not recover across election")
            reader.commit()
        else:
            independent,other = api.consumer(topic,"second")
            with closing(independent):
                if independent.committed(other) is not None:
                    raise ValueError("Nonempty replay group")
                replay = api.read_batch(independent,other,0,messages)
                result["independent_replayed"] = state.ingest(replay)["replayed"]
                independent.commit()
                result["second_offset"] = independent.committed(other)
        if stage!="seed":
            result["journal"] = journal_signature(state.db,topic,messages)
        result.update(committed=reader.committed(tp),end=reader.end_offsets([tp])[tp],
                      messages=state.counts()["messages"])
        atomic_json(home/(stage+".json"),result)
        if stage=="seed":
            os._exit(75)


def check(r,seed,code):
    stage = r["stage"]
    expected = NODES-{seed["partition"]["leader"]} if stage=="degraded" else NODES
    if (stage not in STAGES or not partition_ready(r["partition"],expected)
            or any(r[k]!=seed[k] for k in ("raw_sha256","wire_sha256","topic"))):
        raise ValueError("Unexpected Kafka identity, ISR or dataset")
    if stage=="seed":
        if (code,r["writes"],r["committed"],r["end"],r["messages"])!=(75,513,1,513,513):
            raise ValueError("Wrong RF3 crash boundary")
    else:
        if ((code,r["committed"],r["end"],r["messages"])!=(0,1000,1000,1000)
                or r["journal"]!=seed["control"]["signature"]):
            raise ValueError("RF3 replay differs from the frozen A2 journal")
        if stage=="degraded" and (r["writes"],r["replayed"],r["inserted"])!=(487,512,487):
            raise ValueError("Missing writes with one broker down")
        if stage=="restored" and (r["independent_replayed"],r["second_offset"])!=(1000,1000):
            raise ValueError("Incomplete consumer group replay")


def host(exp):
    from redis_recovery_lifecycle import owned
    from sql_query_lifecycle import BASE,EXPECTED_BASE,details,image_id
    trial = "role-p4-"+uuid4().hex
    home = exp/"kafka_rf3_checks"/trial
    home.mkdir(parents=True)
    os.environ["P4_CLUSTER_ID"] = base64.urlsafe_b64encode(uuid4().bytes).decode().rstrip("=")
    cmd = ["docker","compose","-p",trial,"-f","benchmark/roles/compose_kafka_replicated.yaml","--profile","workers"]
    services = [f"k{i}" for i in sorted(NODES)]
    config = json.loads(subprocess.check_output(cmd+["config","--format","json"]))
    if (not config["networks"]["default"]["internal"] or set(config["services"])!=set(services+["worker"])
            or any(v.get("ports") for v in config["services"].values())
            or config["volumes"]["role-work"]["name"]!=trial+"_role-work"):
        raise ValueError("Unexpected Kafka project boundaries")
    pointer = Path(__file__).resolve().parents[2]/"data_artifacts/dashboard_current.json"
    before = digest(pointer)
    raw = exp/"datasets"/DATASET/"raw.parquet"
    core = core_fingerprint()
    if core!=json.loads((exp/"checkpoints.json").read_bytes())["core_sha256"] or image_id(BASE)!=EXPECTED_BASE:
        raise ValueError("Changed worker image or core")
    image = image_id("apache/kafka:3.9.1")
    report = dict(trial_id=trial,core_sha256=core,raw_sha256=digest(raw),image=image,phases={},
                  harness=freeze_harness(home),ranking_eligible=False,
                  scope="Single Docker host, RF3/min ISR 2. One leader loss only, not multi-host availability.")
    try:
        subprocess.run(cmd+["up","-d","--wait","--wait-timeout","240",*services],check=True)
        servers = {}
        for service in services:
            cid = subprocess.check_output(cmd+["ps","-q",service],text=True).strip()
            servers[service] = owned(details(cid),trial,service,image)
        report["servers"] = servers
        for stage in STAGES:
            if stage=="degraded":
                lost = "k"+str(report["phases"]["seed"]["partition"]["leader"])
                cid = owned(details(servers[lost]),trial,lost,image)
                subprocess.run(["docker","kill","--signal","KILL",cid],check=True)
                if details(cid)["State"]["Running"]:
                    raise RuntimeError("Lost broker still running")
                time.sleep(15)
            elif stage=="restored":
                subprocess.run(["docker","start",cid],check=True)
            response = subprocess.run(cmd+["run","--no-deps","--rm","-T","worker","python",
                "benchmark/roles/kafka_replicated.py","/project/data_artifacts/architecture_benchmark/"+exp.name,trial,stage])
            path = home/(stage+".json")
            if not path.is_file():
                raise RuntimeError(f"RF3 {stage} worker exited {response.returncode} without a report")
            row = json.loads(path.read_bytes())
            if (row["stage"],row["topic"],row["raw_sha256"])!=(stage,trial,report["raw_sha256"]):
                raise ValueError("Cross-trial result")
            check(row,report["phases"].get("seed",row),response.returncode)
            report["phases"][stage] = dict(row,exit_code=response.returncode,sha256=digest(path))
        report.update(status="passed",verified_messages=1000)
    except BaseException as exc:
        report.update(status="failed",error=repr(exc))
        raise
    finally:
        with (home/"servers.log").open("wb") as out:
            subprocess.run(cmd+["logs",*services],stdout=out,stderr=subprocess.STDOUT)
        report["cleanup_exit_code"] = subprocess.run(cmd+["down","-v","--timeout","30"]).returncode
        report.update(production_pointer_unchanged=before==digest(pointer),business_source_unchanged=core==core_fingerprint(),
                      input_unchanged=digest(raw)==report["raw_sha256"])
        if report["cleanup_exit_code"] or not all(v for k,v in report.items() if k.endswith("_unchanged")):
            report["status"]="invalid"
        atomic_json(native_path(home/"kafka_rf3_validation.json"),report)
    if report["status"]!="passed":
        raise RuntimeError("RF3 probe did not pass")


if __name__=="__main__":
    exp = current(sys.argv[1]).resolve()
    if len(sys.argv)==2:
        host(exp)
    else:
        worker(exp,*sys.argv[2:])
