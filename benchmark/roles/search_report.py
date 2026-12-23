"""Validate paired title results before aggregating warm latency and update costs."""
import json
from pathlib import Path
import sys

from experiment import current, digest, core_fingerprint
from a2.config import atomic_json
from broker_timing import quantiles
from broker_report import paired
from search_series import jobs, validate, TERMS, ORIGIN


def summarize(rows):
    if len(rows)!=10 or len({row["trial_id"] for row in rows})!=10:
        raise ValueError("Expected ten distinct search trials")
    shared = None
    stats = {"duckdb":{},"elastic":{}}
    for job,row in zip(jobs(),rows):
        validate(row)
        engine = row["candidate"]
        if any(row[k]!=v for k,v in job["output"]["expected"].items()) or row["status"]!="passed":
            raise ValueError("Search cohort mismatch")
        identity = [row[k] for k in ("dataset_sha256","database_sha256","articles_sha256","answers","core_sha256")]
        identity += [[c["fresh"] for c in row["changes"]],row["setup"]["rows"],
                     [row["harness_sha256"][name] for name in ("search_series.py","elastic_titles.py",
                      "elastic_probe.py","dashboard_queries.py","query_pack.py")]]
        if shared is None:
            shared = identity
        if identity!=shared:
            raise ValueError("Search results or inputs differ")
        if engine=="elastic":
            if (row["index"]["rows"]!=row["setup"]["rows"]["articles"] or row["cleanup_exit_code"]!=0
                    or not row["baseline_image_unchanged"]):
                raise ValueError("Incomplete index or cleanup")
        values = dict(first_pack_s=row["packs"][0]["wall_s"],
                      warm_pack_s=quantiles(p["wall_s"] for p in row["packs"][1:]),
                      terms_s={term:quantiles(p["seconds"][i] for p in row["packs"][1:])
                               for i,term in enumerate(TERMS)},index=row["index"],
                      changes={c["action"]:c["visible_s"] for c in row["changes"]})
        stats[engine][row["repetition"]] = values
    def difference(metric):
        return paired([metric(stats["elastic"][i])-metric(stats["duckdb"][i]) for i in range(1,6)])
    return dict(status="passed",ranking_eligible=False,paired_trials=5,measured_searches=10*21*len(TERMS),
                stats=stats,elastic_minus_duckdb_s=dict(
                    warm_pack_p95=difference(lambda r:r["warm_pack_s"]["p95"]),
                    by_term_p95={term:difference(lambda r:r["terms_s"][term]["p95"]) for term in TERMS},
                    change_to_results={action:difference(lambda r:r["changes"][action])
                                       for action in ("created","updated","deleted")}),
                scope="Seven literal terms, one snapshot per pack. Includes HTTP pagination and decoding. "
                      "Change to results includes source write, optional index sync and fresh searches.")


def run(exp,queue):
    state=json.loads((exp/(queue+".json")).read_bytes())
    plan=exp/(queue+"_plan.json")
    if (not __debug__ or state["phase"]!="gate_queue_complete_remaining_plan_pending"
            or digest(plan)!=state["plan_sha256"] or state["source_sha256"]!=core_fingerprint()
            or json.loads(plan.read_bytes())["jobs"]!=jobs() or len(state["steps"])!=10):
        raise ValueError("Unexpected search queue")
    source=digest(exp/"runs"/ORIGIN/"canonical.duckdb")
    rows=[]
    for job in jobs():
        step=state["steps"][job["name"]]
        proof=step["evidence"]
        path=Path(proof["path"]).resolve()
        if (step["status"]!="passed" or len(step["attempts"])!=1 or not path.is_relative_to(exp)
                or digest(path)!=proof["sha256"]):
            raise ValueError("Invalid search evidence")
        row=json.loads(path.read_bytes())
        if row["core_sha256"]!=state["source_sha256"] or row["database_sha256"]!=source:
            raise ValueError("Search fixture changed")
        rows.append(row)
    report=summarize(rows)
    report.update(plan_sha256=state["plan_sha256"],trial_ids=[r["trial_id"] for r in rows])
    target=exp/(queue+"_report.json")
    if target.exists():
        raise FileExistsError(target)
    atomic_json(target,report)


if __name__=="__main__":
    run(current(sys.argv[1]).resolve(),sys.argv[2])
