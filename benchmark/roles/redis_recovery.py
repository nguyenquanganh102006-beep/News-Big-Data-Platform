"""P4 Redis List AOF restart and manual promotion. Private two-node fixture only."""
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import sys
import time

from experiment import current, digest
from a2.config import atomic_json

DATASET = "W1-1000-s20261201-representative-v1"
# ack, pending, ready, committed journal rows
CUTS = {
    "staged": (1,512,487,513),
    "restart": (513,487,0,513),
    "promote": (1000,0,0,1000),
    "verify": (1000,0,0,1000),
}


def verify_boundary(stage, observed):
    if tuple(observed)!=CUTS[stage]:
        raise ValueError(f"{stage} inconsistent Redis/SQL boundary: {observed}")


def wait_link(client):
    stop = time.monotonic()+90
    while time.monotonic()<stop:
        info = client.info("replication")
        if info["role"]=="slave" and info["master_link_status"]=="up" and not info["master_sync_in_progress"]:
            return
        time.sleep(0.5)
    raise TimeoutError("Replica did not synchronize")


def consume(consumer, tp, messages, count):
    offset = consumer.position(tp)
    rows = consumer.poll(max_records=count).get(tp,[])
    if len(rows)!=count or any(r.offset!=i or r.value!=messages[i] for i,r in enumerate(rows,offset)):
        raise ValueError("Changed delivery order or content")
    return rows


def worker(exp, trial, stage):
    import redis
    from a2.bulk_state import BulkState
    from redis_broker_probe import raw_messages, journal_signature
    from redis_watermark import WatermarkConsumer
    if not re.fullmatch(r"role-p4-[0-9a-f]{32}",trial) or stage not in CUTS:
        raise ValueError("Invalid recovery fixture")
    target = exp/"redis_restart_checks"/trial
    manifest = json.loads((exp/"datasets"/DATASET/"manifest.json").read_bytes())
    dataset = exp/"datasets"/DATASET
    if digest(dataset/"raw.parquet")!=manifest["raw_sha256"]:
        raise ValueError("Changed W1 data")
    messages = raw_messages(dataset,manifest)
    if len(messages)!=1000:
        raise ValueError("Expected 1000 W1 messages")
    replicated = stage in ("staged","restart")
    def connect(host):
        return redis.Redis(host=host,socket_timeout=45,socket_connect_timeout=10,single_connection_client=True)
    replica = connect("replica")
    if replicated:
        wait_link(replica)
    elif stage=="promote":
        if replica.info("replication")["role"]!="slave":
            raise ValueError("Unexpected role before promotion")
        replica.execute_command("REPLICAOF","NO","ONE")
    client = connect("primary") if replicated else replica
    if client.info("replication")["role"]!="master":
        raise ValueError("Expected writable node")
    for node in ([client,replica] if replicated else [client]):
        if node.config_get("appendonly")["appendonly"]!="yes" or node.config_get("appendfsync")["appendfsync"]!="always":
            raise ValueError("AOF always required")
    state = BulkState(Path("/work")/trial/"journal.duckdb")
    consumer = WatermarkConsumer(client,trial,512,trial)
    tp = (trial,0)

    def boundary(node):
        return [int(node.get(consumer.ack) or 0),node.llen(consumer.pending),
                node.llen(consumer.ready),state.counts()["messages"]]

    report = dict(stage=stage,topic=trial,raw_sha256=manifest["raw_sha256"],
                  server_run_id=client.info("server")["run_id"],before=boundary(client))
    if stage=="staged":
        if report["before"]!=[0,0,0,0] or client.exists(consumer.end):
            raise ValueError("Nonempty initial queue")
        for i,payload in enumerate(messages):
            if consumer.send(i,payload)!=1:
                raise ValueError("Producer offset mismatch")
    else:
        verify_boundary(list(CUTS)[list(CUTS).index(stage)-1],report["before"])
    consumer.assign([tp])
    if stage=="staged":
        state.ingest(consume(consumer,tp,messages,1))
        consumer.commit()
        state.ingest(consume(consumer,tp,messages,512))
    elif stage=="restart":
        report["replayed"] = state.ingest(consume(consumer,tp,messages,512))["replayed"]
        if report["replayed"]!=512:
            raise ValueError("Durable unacknowledged offsets were lost")
        consumer.commit()
        consume(consumer,tp,messages,487)
    elif stage=="promote":
        report["inserted"] = state.ingest(consume(consumer,tp,messages,487))["inserted"]
        if report["inserted"]!=487:
            raise ValueError("Uncommitted deliveries changed after failover")
        consumer.commit()
    elif consumer.poll(timeout_ms=0):
        raise ValueError("Residual delivery after acknowledged completion")
    if not replicated:
        report["journal"] = journal_signature(state.db,trial,messages)
    # A dedicated connection fences the previously issued queue commands.
    client.set(trial+":fence",stage)
    report["fsync"] = client.execute_command("WAITAOF",1,int(replicated),30000)
    if report["fsync"][0]!=1 or report["fsync"][1]<int(replicated):
        raise RuntimeError("AOF fence not reached")
    report["after"] = boundary(client)
    verify_boundary(stage,report["after"])
    if replicated:
        report["mirror"] = boundary(replica)
        verify_boundary(stage,report["mirror"])
    report["wire_sha256"] = sha256(b"".join(sha256(m).digest() for m in messages)).hexdigest()
    atomic_json(target/(stage+".json"),report)
    if replicated:
        os._exit(75)  # Abrupt consumer loss, leave DuckDB to recover its WAL.
    state.close()


if __name__=="__main__":
    worker(current(sys.argv[1]).resolve(),sys.argv[2],sys.argv[3])
