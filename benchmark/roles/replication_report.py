"""Validate individual fault reports before comparing W1 journal identity."""
import json
from pathlib import Path
import sys

from experiment import current, digest
from kafka_replicated import STAGES, check
from redis_recovery_lifecycle import check as redis_check
from redis_recovery import CUTS


def load(exp,queue,folder,step):
    state = json.loads((exp/(queue+".json")).read_bytes())
    job = state["steps"][step]
    proof = Path(job["evidence"]["path"]).resolve()
    if (state["phase"]!="gate_queue_complete_remaining_plan_pending" or job["status"]!="passed"
            or digest(exp/(queue+"_plan.json"))!=state["plan_sha256"]
            or proof.parent.parent!=exp/folder or digest(proof)!=job["evidence"]["sha256"]):
        raise ValueError("Invalid replication queue or evidence")
    result = json.loads(proof.read_bytes())
    if (result["trial_id"]!=proof.parent.name or result["status"]!="passed"
            or result["core_sha256"]!=state["source_sha256"] or result["cleanup_exit_code"]!=0
            or not result["business_source_unchanged"] or not result["production_pointer_unchanged"]):
        raise ValueError("Invalid preservation or cleanup proof")
    for name,stage in result["phases"].items():
        if not name.isidentifier():
            raise ValueError("Unexpected phase name")
        path = proof.parent/(name+".json")
        if (digest(path)!=stage["sha256"] or
                json.loads(path.read_bytes())!={k:v for k,v in stage.items() if k not in ("exit_code","sha256")}):
            raise ValueError("Phase file does not match aggregate proof")
    return result,job["evidence"]["sha256"]


def verify(control,redis,kafka):
    expected = control["phases"]["verify"]
    if (not control["recovery_verified"] or not control["fixture_unchanged"] or expected["committed"]!=1000
            or expected["independent_replay"]!=1000 or expected["messages"]!=1000):
        raise ValueError("Incomplete Kafka RF1 control")
    for result in (redis,kafka):
        if (result["core_sha256"]!=control["core_sha256"] or not result["input_unchanged"]
                or result["raw_sha256"]!=control["dataset_sha256"] or result["verified_messages"]!=1000):
            raise ValueError("Cross-profile input mismatch")
    previous = None
    for stage in CUTS:
        r = redis["phases"][stage]
        redis_check(stage,r,r["exit_code"],previous,redis["trial_id"],control["dataset_sha256"])
        previous = r
    seed = kafka["phases"]["seed"]
    for stage in STAGES:
        r = kafka["phases"][stage]
        if (r["stage"]!=stage or r["topic"]!=kafka["trial_id"] or r["raw_sha256"]!=control["dataset_sha256"]
                or r["wire_sha256"]!=previous["wire_sha256"]):
            raise ValueError("RF3 message bytes differ from Redis")
        check(r,seed,r["exit_code"])
    if r["journal"]!=previous["journal"] or r["journal"]!=expected["signature"]:
        raise ValueError("Journal differs from Kafka RF1 control")
    return dict(status="passed",ranking_eligible=False,core_sha256=control["core_sha256"],
                dataset_sha256=control["dataset_sha256"],wire_sha256=r["wire_sha256"],
                journal=r["journal"],messages=1000,replayed_after_commit=512,
                scope="Journal equivalence only. Redis manual promotion, Kafka elected leader. One Docker host.")


if __name__=="__main__":
    exp = current(sys.argv[1]).resolve()
    control,a = load(exp,"p4_kafka_fault_w1_v7","kafka_checks","kafka_fault")
    redis,b = load(exp,"p4_redis_replication_w1_v1","redis_restart_checks","redis_recovery")
    kafka,c = load(exp,"p4_kafka_rf3_w1_v1","kafka_rf3_checks","kafka_rf3_recovery")
    summary = verify(control,redis,kafka)
    summary["proofs"] = dict(kafka_rf1=a,redis=b,kafka_rf3=c)
    with (exp/"p4_replication_report_v1_result.json").open("x",encoding="utf8") as out:
        json.dump(summary,out,indent=2)
