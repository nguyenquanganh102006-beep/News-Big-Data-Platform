"""Derive rankings from locked official run evidence, never from a manually filled scorecard."""
import argparse
from collections import Counter, defaultdict
import json
from statistics import fmean

from . import monitor, resume, scoring, summary, workloads


def number(value):
    scoring.normalized([value], "lower")  # shared finite, nonnegative numeric validation
    return value


def group_name(row):
    return "/".join(str(row[k]) for k in ("scenario", "size", "users", "scope"))


def average(rows):
    if not rows or any(set(row) != set(rows[0]) for row in rows):
        raise ValueError("Missing or inconsistent metrics")
    return {k: fmean(number(row[k]) for row in rows) for k in rows[0]}


def measure(row, failures):
    """One row per class per repetition, so a long trace cannot outvote another."""
    elapsed=number(row["metrics"].get("seconds"))
    if not elapsed:
        raise ValueError("No workload duration")
    qids=defaultdict(list)
    for sample in row["samples"]:
        if sample["qid"]!="AQ8":
            qids[sample["qid"]].append(sample)
    for qid, samples in qids.items():
        for s in samples:
            number(s.get("ms"))
        m=monitor.summary(samples, elapsed)
        key=group_name(row)+"::"+qid
        if row["scenario"] in ("mixed","read_write"):
            attempts=len(samples)+len(failures[qid])
            timeout=m["timeouts"]+sum(err=="TimeoutError" for err in failures[qid])
            errors=m["errors"]+len(failures[qid])-timeout
            yield "concurrency",key,dict(multi_p95_ms=m["p95_ms"],multi_qps=m["success_qps"],
                                         error_rate=errors/attempts,timeout_rate=timeout/attempts)
        else:
            yield "performance",key,dict(p50_ms=m["p50_ms"],p95_ms=m["p95_ms"],success_qps=m["success_qps"])


def profile(engine, rows, failures):
    groups=defaultdict(list)
    visibility=defaultdict(list)
    resource=defaultdict(list)
    stale=[]
    for row in rows:
        scenario=row["scenario"]
        if scenario=="refresh":
            continue  # separate report only, including N/A for direct
        stack=row["stack"]
        cpu=number(stack.get("cpu_seconds"))
        if scenario in ("sync","read_write"):
            updates=row["updates"]
            if len(updates)!=(14 if scenario=="sync" else 12):
                raise ValueError("Incomplete update trace")
            visibility[scenario].append(dict(
                visibility_p95_ms=monitor.percentile([number(u.get("visibility_ms")) for u in updates],.95),
                transfer_bytes_per_update=fmean(number(u.get("transfer_bytes")) for u in updates)))
            if scenario=="sync":
                resource["sync_cpu_s_per_update"].append(cpu/len(updates))
                continue
            stale.append(sum(number(u.get("stale_responses")) for u in updates)/row["requests"])
        for axis,group,values in measure(row,failures[row["run_key"]]):
            groups[axis,group].append(values)
        if scenario=="mixed":
            total=number(row["storage"].get("storage_bytes"))+number(row["source_usage"].get("storage_bytes"))
            if not total:
                raise ValueError("Storage footprint unavailable")
            resource["storage_bytes"].append(total)
        if scenario!="read_write":
            successful=sum(s["ok"] for s in row["samples"])
            resource["cpu_s_per_request"].append(cpu/successful)
            resource["peak_ram_mib"].append(number(stack.get("stack_peak_bytes"))/2**20)
    axes={k:{} for k in scoring.CONFIG["metrics"]}
    for (axis,group),values in groups.items():
        axes[axis][group]=average(values)
    if not stale or max(stale)>1 or set(visibility)!={"sync","read_write"}:
        raise ValueError("Missing or inconsistent freshness")
    axes["freshness"]["updates"]=dict(average([average(group) for group in visibility.values()]),
                                       stale_rate=fmean(stale))
    axes["resources"]["stack"]={k:fmean(values) for k,values in resource.items()}
    axes["operations"]["architecture"]=scoring.CONFIG["operations"][engine]
    return dict(correct=True,axes=axes)


def validate(row, cell, lock):
    if (row.get("correctness") is not True or any(row.get(k)!=v for k,v in cell.items())
            or row.get("engine_config_hash")!=lock["config"][cell["engine"]]
            or row.get("hardware")!=lock["hardware"]):
        raise ValueError("Run differs from locked session")
    stack=row["stack"]
    from .launch import services
    expected_names={*services(cell["engine"],cell["scope"]),"client"}
    if (set(stack["services"])!=expected_names or set(stack.get("pressure",{}))!=expected_names or
        any(any(metrics.values()) for metrics in stack["pressure"].values()) or
        stack["complete_samples"]<2 or stack["missing_samples"] or
        any(s.get("oom_killed") or s.get("peak_swap_bytes") for s in stack["services"].values())):
        raise ValueError("Missing stack coverage or resource violation")
    if cell["scenario"] in ("sync","catalog","read_write"):
        required=14 if cell["scenario"]=="sync" else 12
        if len(row["updates"])!=required:
            raise ValueError("Incomplete AQ8 evidence")
        for update in row["updates"]:
            number(update.get("visibility_ms"))
            number(update.get("commit_ms"))
            if row["engine"] not in ("AN0","AN4"):
                number(update.get("sync_ms"))
    if cell["scenario"]=="refresh":
        if cell["engine"] in ("AN0","AN4"):
            if row.get("full_refresh_status")!="NOT_APPLICABLE" or row["samples"]:
                raise ValueError("Direct candidate cannot rebuild a mirror")
            number(row["initial_commit"].get("commit_ms"))
            return
        number(row.get("full_refresh_ms"))
    expected=Counter(workloads.sequence(cell))
    if cell["scenario"]=="read_write":
        expected["AQ8"]+=1
    actual=Counter(s["qid"] for s in row["samples"] if s.get("ok") is True)
    if actual!=expected or len(row["samples"])!=sum(expected.values()):
        raise ValueError("Query trace mismatch for "+row["run_key"])


def rank(folder):
    from .launch import approval
    from .pilot import evidence,reduced_scope
    pilot_lock=json.loads((folder/"lock.json").read_bytes())
    lock=pilot_lock
    if reduced_scope(pilot_lock,approval()):
        lock=json.loads((folder/"official-lock.json").read_bytes())
        if lock["hardware"]!=pilot_lock["hardware"]:
            raise ValueError("Hardware changed since pilot")
    from .resume import official_history
    previous=lock
    lock,prior_keys=official_history(folder,previous)
    intermediate=lock
    lock,intermediate_keys=official_history(folder,intermediate,
        filename="official-part-log.json",ledger="part-log-policy.json")
    if (approval()!=lock["approval"] or
            json.loads((folder/"approved.json").read_bytes())["pilot"]!=evidence(folder)[0] or
            json.loads((folder/"approved.json").read_bytes())["approval"]!=lock["approval"]):
        raise ValueError("Matrix or score specification lacks matching approval")
    runs={}
    failures=defaultdict(lambda:defaultdict(list))
    for row in summary.attempts(folder):
        key=row["run_key"]
        if row["status"]=="PASS":
            if row!=json.loads((folder/key/"passed.json").read_bytes()):
                raise ValueError("Checkpoint and raw evidence differ")
            runs[key]=row
        else:
            for sample in row.get("samples",[]):
                if not sample.get("ok") and sample.get("error"):
                    failures[key][sample["qid"]].append(sample.get("error"))
    for path in folder.glob("*/*.timeout"):
        if not summary.active_key(path.parent.name):
            continue
        timeout=json.loads(path.read_bytes())
        failures[timeout["run_key"]][timeout["qid"]].append("TimeoutError")
    profiles={}
    datasets={}
    sequences={}
    for engine in workloads.CONFIG["engines"]:
        rows=[]
        for stage in ("correctness","pilot","official"):
            for cell in workloads.cells(stage,engine):
                for rep in range(1,cell["repetitions"]+1):
                    key=f'{cell["cell"]}-{rep}'
                    if key not in runs or runs[key]["rep"]!=rep:
                        raise ValueError("Missing successful run "+key)
                    row=runs[key]
                    measured=previous if key in prior_keys else lock
                    if key in intermediate_keys:
                        measured=intermediate
                    validate(row,cell,measured if stage=="official" else pilot_lock)
                    signature=(row["dataset_id"],row["dataset_checksum"])
                    if not all(signature) or datasets.setdefault(row["size"],signature)!=signature:
                        raise ValueError("Incompatible dataset")
                    key=(stage,cell["scenario"],cell["users"],cell["size"])
                    trace=row.get("sequence_sha256")
                    if not trace or sequences.setdefault(key,trace)!=trace:
                        raise ValueError("Inconsistent query parameters")
                    if stage=="official":
                        rows.append(row)
        profiles[engine]=profile(engine,rows,failures)
    scores=scoring.sensitivity(profiles,approved=True)
    rankings={}
    for name,values in scores.items():
        rankings[name]=[dict(engine=k,score=v,rank=1+sum(s>v for s in values.values()))
                        for k,v in sorted(values.items(),key=lambda x:(-x[1],x[0]))]
    result=dict(version=3,approval=lock["approval"],profiles=profiles,
                axes=scoring.axes_for(profiles,approved=True),rankings=rankings)
    path=folder/"summary"/"ranking_v3.json"
    if path.exists() and json.loads(path.read_bytes())!=result:
        raise ValueError("Preserve prior ranking and use a new session")
    resume.atomic(path,result)
    return path


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--session",required=True)
    print(rank(resume.session(parser.parse_args().session)))
