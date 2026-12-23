"""W4 evidence review. Group membership is independent of the chosen anchor."""
from collections import Counter, defaultdict
import json
import math
from pathlib import Path
import shutil
import sys
from tempfile import TemporaryDirectory
import zipfile

from broker_report import paired
from broker_timing import quantiles
from experiment import current, digest
from matching_isolated import assignments, inputs, plan


def grouping(mapping, counts):
    groups = defaultdict(set)
    for key, anchor in mapping.items():
        if anchor is not None:
            groups[anchor].add(key)
    linked = sum(map(len, groups.values()))
    if (any(anchor not in members for anchor,members in groups.items()) or
            counts != dict(articles=len(mapping),events=len(groups),linked=linked,pending=len(mapping)-linked)):
        raise ValueError("Assignment counts or anchors inconsistent")
    return groups


def differences(mappings, counts, keys):
    if any(set(mappings[mode]) != keys for mode in ("batch","stream")):
        raise ValueError("Different W4 article set")
    batch, stream = mappings["batch"], mappings["stream"]
    bg, sg = grouping(batch,counts["batch"]), grouping(stream,counts["stream"])
    categories = Counter()
    intersections = Counter()
    for key in keys:
        left,right = batch[key],stream[key]
        if left is None or right is None:
            categories["both_pending" if left==right else
                       "batch_only_linked" if right is None else "stream_only_linked"] += 1
        else:
            intersections[left,right] += 1
            categories["different_members" if bg[left]!=sg[right] else
                       "same_members_other_anchor" if left!=right else "same_group"] += 1
    def pairs(sizes):
        return sum(n*(n-1)//2 for n in sizes)
    common = pairs(intersections.values())
    return dict(articles=dict(categories), total=len(keys),
                changed_assignment_or_anchor=sum(batch[k]!=stream[k] for k in keys),
                same_event_pairs=dict(both=common,batch_only=pairs(map(len,bg.values()))-common,
                                      stream_only=pairs(map(len,sg.values()))-common))


def review_details(directory, mapping, threshold):
    import duckdb
    selected = {k for k,v in mapping["stream"].items() if v and mapping["batch"][k] is None}
    with duckdb.connect(str(directory/"canonical.duckdb"),read_only=True) as db:
        reviews = dict(db.execute("SELECT article_key,decision_details FROM canonical_match_reviews WHERE status='pending'").fetchall())
    with duckdb.connect(str(directory/"provisional.duckdb"),read_only=True) as db:
        links = dict(db.execute("SELECT article_key,score_details FROM provisional_event_articles").fetchall())
    triggers, stream, reasons, times = Counter(),Counter(),Counter(),Counter()
    for key in selected:
        review = json.loads(reviews[key])
        stream.update(json.loads(links[key])["reasons"])
        reasons.update(review["reasons"])
        if review["reasons"]!=["ambiguous_or_insufficient_match"]:
            continue
        candidates = [s for s in review["scores"] if not s["conflicts"] and
                      (s["score"]>=threshold or s["evidence"]["shared_places"] or s["evidence"]["shared_identifiers"])]
        if not candidates:
            raise ValueError("No recorded review trigger")
        signals = set()
        for s in candidates:
            if s["score"]>=threshold:
                signals.add("score")
            for field in ("shared_places","shared_identifiers"):
                if s["evidence"][field]:
                    signals.add(field)
        triggers["+".join(sorted(signals))] += 1
        deltas = [s["evidence"]["delta_hours"] for s in candidates]
        times["unknown" if None in deltas else "all_over_24h" if min(deltas)>24 else "any_within_24h"] += 1
    return dict(articles=len(selected),batch_reasons=dict(reasons),stream_reasons=dict(stream),
                review_threshold=threshold,review_signals=dict(triggers),review_candidate_time=dict(times))


def pilot(exp):
    job = json.loads((exp/"p0_remaining_functional_v6.json").read_bytes())["steps"]["matching_W4_first"]
    path = Path(job["evidence"]["path"]).resolve()
    if job["status"]!="passed" or path.parent.parent!=exp/"matching_checks" or digest(path)!=job["evidence"]["sha256"]:
        raise ValueError("Invalid pilot proof")
    r = json.loads(path.read_bytes())
    frame, reference = inputs(exp)
    if (r["status"]!="passed" or r["reference_sha256"]!=reference or r["id"]!=path.parent.name
            or not r["business_source_unchanged"] or not r["production_pointer_unchanged"]):
        raise ValueError("Invalid pilot input")
    manifest = json.loads((path.parent/"artifact_archive.json").read_bytes())
    archive = exp/"exports"/(r["id"]+".evidence.zip")
    if digest(archive)!=manifest["sha256"]:
        raise ValueError("Pilot archive changed")
    with TemporaryDirectory() as tmp, zipfile.ZipFile(archive) as z:
        if z.read("matching_validation.json")!=path.read_bytes():
            raise ValueError("Mismatched pilot validation")
        mappings = {}
        for mode,file in (("batch","canonical.duckdb"),("stream","provisional.duckdb")):
            db = Path(tmp)/file
            with z.open(file) as src, db.open("xb") as out:
                shutil.copyfileobj(src,out)
            mappings[mode] = assignments(db,mode)
        threshold = json.loads((exp/"auxiliary_manifest.json").read_bytes())["matching"]["review_threshold"]
        details = review_details(Path(tmp),mappings,threshold)
    counts = r["correctness"]["counts"]
    return dict(trial_id=r["id"],reference_sha256=reference,archive_sha256=manifest["sha256"],
                evidence_sha256=job["evidence"]["sha256"],counts=counts,
                differences=differences(mappings,counts,set(frame["article_key"])),stream_only=details,
                ranking_eligible=False,scope="One shared-process W4 pilot. Assignment comparison only.")


def summarize(rows):
    metrics = ("duration_s","encoder_warmup_s","worker_wall_s","setup_and_exit_s",
               "cpu_s","rss_peak_bytes","throughput","output_bytes")
    output = {}
    for cache in ("cold","warm"):
        runs = sorted((r for r in rows if r["cache_profile"]==cache),key=lambda r:r["repetition"])
        if [r["repetition"] for r in runs]!=list(range(1,6)):
            raise ValueError("Incomplete W4 repetitions")
        profile = {}
        for mode in ("batch","stream"):
            trials = [r["modes"][mode] for r in runs]
            for t in trials:
                if (t["mode"]!=mode or t["cache_profile"]!=cache or t["vectors_before"]!=int(cache=="warm")
                        or t["vectors_after"]<=t["vectors_before"] or t["duration_s"]<=0
                        or (t["encoder_warmup_s"]>0)!=(cache=="warm")
                        or not math.isclose(t["throughput"]*t["duration_s"],3228)
                        or not math.isclose(t["worker_wall_s"],t["duration_s"]+t["encoder_warmup_s"]+t["setup_and_exit_s"])):
                    raise ValueError("Inconsistent timing or cache state")
            profile[mode] = {k:dict(quantiles(t[k] for t in trials),minimum=min(t[k] for t in trials))
                             for k in metrics}
        profile["stream_minus_batch_s"] = paired([r["modes"]["stream"]["duration_s"]-
                                                r["modes"]["batch"]["duration_s"] for r in runs])
        output[cache] = profile
    return output


def report(exp, queue):
    frame, reference = inputs(exp)
    keys = set(frame["article_key"])
    state = json.loads((exp/(queue+".json")).read_bytes())
    path = exp/(queue+"_plan.json")
    spec = json.loads(path.read_bytes())
    if (digest(path)!=state["plan_sha256"] or state["phase"]!="gate_queue_complete_remaining_plan_pending"
            or len(state["steps"])!=10 or spec!=plan(queue,spec["requires_queue"][:-5],reference)):
        raise ValueError("Unexpected W4 series")
    policy = json.loads((exp/"auxiliary_manifest.json").read_bytes())["matching"]
    rows, signatures, trials = [],{},[]
    for entry in spec["jobs"]:
        job = state["steps"][entry["name"]]
        proof = Path(job["evidence"]["path"]).resolve()
        if (job["status"]!="passed" or len(job["attempts"])!=1 or proof.parent.parent!=exp/"matching_checks"
                or proof.name!="isolated_validation.json" or digest(proof)!=job["evidence"]["sha256"]):
            raise ValueError("Unverified W4 trial")
        r = json.loads(proof.read_bytes())
        if (r["trial_id"]!=proof.parent.name or r["core_sha256"]!=state["source_sha256"]
                or any(r[k]!=v for k,v in entry["output"]["expected"].items())):
            raise ValueError("Trial metadata differs from plan")
        mapping = {}
        for mode,radius in (("batch",48),("stream",24)):
            path = proof.parent/(mode+"_assignments.json")
            t = r["modes"][mode]
            if (t["config"]!=dict(policy,radius_hours=radius) or t["reference_sha256"]!=reference
                    or digest(path)!=t["assignments_sha256"]):
                raise ValueError("Changed policy, assignments or inputs")
            mapping[mode] = json.loads(path.read_bytes())
            if signatures.setdefault(mode,t["assignments_sha256"])!=t["assignments_sha256"]:
                raise ValueError("W4 assignments vary across repetitions")
        counts = r["correctness"]["counts"]
        comparison = differences(mapping,counts,keys)
        if comparison["changed_assignment_or_anchor"]!=r["different_assignment_or_anchor"]:
            raise ValueError("Assignment difference does not match retained outputs")
        rows.append(r)
        trials.append(dict(id=r["trial_id"],sha256=job["evidence"]["sha256"],name=entry["name"]))
    return dict(status="passed",ranking_eligible=False,core_sha256=state["source_sha256"],
                reference_sha256=reference,trials=trials,statistics=summarize(rows),counts=counts,
                differences=comparison,assignments_sha256=signatures,
                scope="Matching only. Different policies, no labeled accuracy inference.")


if __name__=="__main__":
    root = current(sys.argv[1]).resolve()
    result = report(root,sys.argv[2])
    with (root/(sys.argv[2]+"_report.json")).open("x",encoding="utf8") as out:
        json.dump(result,out,indent=2)
