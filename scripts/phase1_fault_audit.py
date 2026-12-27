"""Check trial invariants and export request and replica evidence, without Docker."""
import argparse
import csv
from datetime import datetime
import json
from pathlib import Path


def write(folder, name, fields, rows):
    with (folder/name).open("w", newline="",encoding="utf8") as f:
        writer=csv.writer(f,lineterminator="\n")
        writer.writerow(fields.split())
        writer.writerows(rows)


def audit(folder):
    data=sorted((json.loads(p.read_bytes()) for p in (folder/"raw").glob("rf*.json")),
                key=lambda d:d["sequence"])
    if [d["rf"] for d in data]!=[1,2,3,2,3,1] or len({d["manifest_sha256"] for d in data})!=1:
        raise ValueError("unexpected trials or datasets")
    blocks, attempts, events = [], [], []
    for d in data:
        rf, run, victim = d["rf"],d["run"],d["victim_addr"]
        m=d["metrics"]
        pre=d["placements"][0]["blocks"]
        last=d["placements"][-1]["blocks"]
        ok=(d["valid"] and not d["errors"] and len(d["nodes"])==3 and
            len(pre)==12 and len(last)==12 and
            all(len(set(b["locations"]) & set(d["nodes"]))==rf for b in pre.values()) and
            all(len(set(b["locations"]) & set(d["restored_nodes"]))==rf for b in last.values())
            and d["reads"]["before"]["sha256"]==d["expected_sha256"]
            and m["restored_under_replicated"]==0 and m["restored_verified"]
            and victim in d["dead_event"] and victim in pre["base/part-00000.parquet"]["locations"])
        if not ok:
            raise ValueError(f"bad trial {rf}/{run}")
        for snap in d["placements"]:
            for key,b in snap["blocks"].items():
                if b["block_id"]!=pre[key]["block_id"]:
                    raise ValueError("block identity changed")
                blocks.append([rf,run,snap["phase"],snap["utc"],snap["finished"],key,
                               b["block_id"],"|".join(b["locations"]),snap["under_replicated"]])
        def delay(t):
            return (datetime.fromisoformat(t)-datetime.fromisoformat(d["stop_return"])).total_seconds()
        if any(len(p["live"])<2 for p in d["polls"]):
            raise ValueError("more than one node unavailable")
        for label,state in list(d["reads"].items())+[(f"probe{i}",p) for i,p in enumerate(d["probes"])]:
            if len(state["requests"])!=12:
                raise ValueError("incomplete request set")
            for key,logs in state["requests"].items():
                for i,a in enumerate(logs):
                    if i and logs[i-1]["target"] and logs[i-1]["target"] not in a["excluded"]:
                        raise ValueError("retry did not exclude prior target")
                    attempts.append([rf,run,label,key,i,a["start"],a["finish"],a["seconds"],
                                     a["nn_http"],a["dn_http"],a["target"],a.get("node"),a["location"],
                                     "|".join(a["excluded"]),a["ok"],a.get("error")])
        events.append([rf,run,d["victim"],d["container_finished_at"],d["stop_return"],
                       delay(d["reads"]["no_retry"]["start"]),delay(d["reads"]["retry"]["start"]),
                       d["dead_event"].split()[0],d["reads"]["confirmed"]["start"],d["start_request"],
                       m["detection_s"],m["registration_s"],m["recovery_s"],m["replication_s"]])
    write(folder,"placements.csv","rf run phase start end file block_id replicas under_replicated_total",blocks)
    write(folder,"attempts.csv","rf run phase file attempt start end seconds nn_http dn_http address node redirect excluded ok error",attempts)
    write(folder,"timeline.csv","rf run victim stopped stop_return no_retry_offset_s retry_offset_s nn_log confirmed_start restart detection_s registration_s recovery_s replication_s",events)
    print(f"{len(data)} trials, {len(blocks)} block observations, {len(attempts)} attempts")


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--folder",type=Path,default=Path("docs/benchmark/phase_1_fault"))
    audit(parser.parse_args().folder)
