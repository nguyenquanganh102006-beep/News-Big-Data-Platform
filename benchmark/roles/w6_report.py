"""Audit all W6 samples before exporting paired comparisons."""
import argparse
from collections import defaultdict
import json
import math
from pathlib import Path
from statistics import median

from broker_report import paired, observations, resource_window
from experiment import current, digest
from w6_sql import validate, ENGINES, plan, ORIGIN


def visibility(group):
    """Measure response completion after publication, including the reader barrier."""
    phases = ("first","warm","overlap","after","rollback")
    rows = group["samples"]
    n = group["clients"]
    if n not in (1,5,10) or len(rows)!=5*n:
        raise ValueError("Invalid group size")
    sets = {phase:[r for r in rows if r["phase"]==phase] for phase in phases}
    previous = 0
    for phase,items in sets.items():
        if sorted(r["client"] for r in items)!=list(range(n)):
            raise ValueError("Missing client or repeated request")
        for row in items:
            if (row["generation"]!=int(phase=="after")
                    or row["sha256"]!=group["expected_sha256"][row["generation"]]):
                raise ValueError("Incorrect version observed")
            if (not previous<=row["start"]<=row["end"] or not math.isfinite(row["end"])
                    or len(row["seconds"])!=14 or any(not math.isfinite(t) or t<0 for t in row["seconds"].values())
                    or sum(row["seconds"].values())>row["end"]-row["start"]+1e-7):
                raise ValueError("Inconsistent request timeline")
        previous = max(r["end"] for r in items)
    switch, rollback = group["changes"]
    if (switch["generation"]!=1 or rollback["generation"]!=0
            or not all(r["start"]<=switch["start"]<=switch["end"]<=r["end"] for r in sets["overlap"])
            or not max(r["end"] for r in sets["after"])<=rollback["start"]<=rollback["end"]
            <=min(r["start"] for r in sets["rollback"])):
        raise ValueError("Publication outside intended phase")
    result = dict(last_old_completion_s=max(r["end"] for r in sets["overlap"])-switch["end"])
    for name,phase,change in (("publish","after",switch),("rollback","rollback",rollback)):
        complete = [r["end"]-change["end"] for r in sets[phase]]
        result[name+"_switch_s"] = change["end"]-change["start"]
        result[name+"_first_completion_s"] = min(complete)
        result[name+"_all_completed_s"] = max(complete)
    return result


def paired_stats(measurements):
    out = {}
    if set(measurements) != set(ENGINES):
        raise ValueError("Incomplete engine coverage")
    for engine in ENGINES:
        data = measurements[engine]
        if sorted(data) != [1,2,3,4,5]:
            raise ValueError("Five matched repetitions required")
        values = [data[i] for i in sorted(data)]
        out[engine] = dict(median=median(values), minimum=min(values), maximum=max(values), values=values)
    for engine in ENGINES[1:]:
        out[engine]["minus_duckdb"] = paired([x-y for x,y in zip(out[engine]["values"],out["duckdb"]["values"])])
    return out


def report(exp, queue):
    state = json.loads((exp/(queue+".json")).read_bytes())
    specfile = exp/(queue+"_plan.json")
    assert state["phase"] == "gate_queue_complete_remaining_plan_pending"
    assert digest(specfile) == state["plan_sha256"]
    spec = json.loads(specfile.read_bytes())
    assert spec["id"] == queue and spec["jobs"] == plan("unused")["jobs"]
    assert len(state["steps"]) == 15
    source = digest(exp/"runs"/ORIGIN/"canonical.duckdb")
    stats = observations(exp,state)
    criteria = defaultdict(lambda: defaultdict(dict))
    delays = defaultdict(lambda: defaultdict(dict))
    shared = None
    trials = []
    for item in spec["jobs"]:
        control = state["steps"][item["name"]]
        assert control["status"] == "passed" and len(control["attempts"]) == 1
        proof = control["evidence"]
        path = Path(proof["path"]).resolve()
        assert path.is_relative_to(exp) and digest(path) == proof["sha256"]
        result = json.loads(path.read_bytes())
        validate(result)
        assert result["status"] == "passed" and result["core_sha256"] == state["source_sha256"]
        assert result["database_sha256"] == source
        assert all(result[key] == value for key,value in item["output"]["expected"].items())
        engine = result["candidate"]
        rep = result["repetition"]
        fields = ("query_generations.py","w6_sql.py","query_pack.py","dashboard_queries.py",
                  "cache_latency.py","spark_query_probe.py","presto_queries.py","presto_probe.py","query_service.py")
        identity = dict(dataset=result["dataset_sha256"], query=result["groups"][0]["query_sha256"],
                        generations=result["groups"][0]["expected_sha256"],
                        harness={k:result["harness_sha256"][k] for k in fields})
        if shared is None:
            shared = identity
        assert identity == shared
        info = {k:result[k] for k in ("candidate","version","trial_id","repetition","worker_cpu_s",
                "peak_worker_bytes","worker_io","worker_limits","engine_setup_s","update_s")}
        info["proof_sha256"] = proof["sha256"]
        if engine == "presto":
            assert result["cleanup_exit_code"] == 0 and result["baseline_image_unchanged"]
            info["server_during_packs"] = resource_window(stats, result["server_id"], dict(
                started_unix=result["packs_started_unix"], finished_unix=result["packs_finished_unix"]))
        trials.append(info)
        for index, group in enumerate(result["groups"]):
            for metric,value in visibility(group).items():
                delays[f'{group["clients"]}/{metric}'][engine][rep] = value
            for phase, figures in group["phases"].items():
                label = str(group["clients"]) + "/" + phase
                criteria[label+"/pack"][engine][rep] = figures["pack_s"]["p95"]
                for name, dist in figures["query_s"].items():
                    criteria[label+"/"+name][engine][rep] = dist["p95"]
            if index == 0:
                info["first_clients"] = group["clients"]
    assert len(criteria) == 3*5*15
    if len(delays)!=21:
        raise ValueError("Incomplete visibility measurements")
    return dict(identity=shared, source_database_sha256=source, plan_sha256=state["plan_sha256"],
                status="passed",visibility_s={k:paired_stats(v) for k,v in sorted(delays.items())},
                visibility_scope="Switch end to completed query pack. Includes coordination and old reads finishing. "
                                 "Excludes browser refresh and prebuilding the new version.",
                trials=trials, packs=1200, queries=16800,
                p95_s={k:paired_stats(v) for k,v in sorted(criteria.items())},
                scope="Each repetition uses one new worker. First is the first pack for this client group. "
                      "Overlap pack time includes rendezvous. Publication switches a prebuilt snapshot. "
                      "One pack per client and phase, so p95 is the maximum with 1, 5 or 10 clients.")


if __name__ == "__main__":
    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument("experiment")
    args.add_argument("queue")
    args.add_argument("output", type=Path)
    options = args.parse_args()
    data = report(current(options.experiment).resolve(), options.queue)
    with options.output.open("x",encoding="utf8") as f:
        json.dump(data, f, indent=2, allow_nan=False)
