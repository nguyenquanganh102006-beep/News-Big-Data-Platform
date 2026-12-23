"""Break down the same live offset at p95, after validating the mixed cohort."""
from hashlib import sha256
import json
import math
from pathlib import Path
import re
import sys

from experiment import current
from broker_timing import quantiles
from replay_mixed_report import compare


def speed_delays(record, history, p95):
    """Match each Lambda live offset to its own private commit and public read."""
    speed = record["driver"]["speed"]
    sent = record["timing"]["sent_s"]
    rows = record["publications"][1:]
    if [c["end"] for c in speed["cuts"]] != [r["end"] for r in rows]:
        raise ValueError("Mismatched Lambda cuts")
    commits, waits, cuts = [], [], []
    last = speed["start_s"]
    for cut, row in zip(speed["cuts"], rows):
        at = cut["committed_s"]
        end = cut["end"] - history
        if (not len(commits) < end <= len(sent) or not last <= at <= row["project_start_s"]
                or at < sent[end-1] or not math.isfinite(at)):
            raise ValueError("Invalid Lambda commit time or boundary")
        cuts.append(dict(end=cut["end"], commit_from_start_s=at-record["start_s"],
                         last_send_to_commit_s=at-sent[end-1],
                         commit_to_project_s=row["project_start_s"]-at,
                         commit_to_read_s=row["read_s"]-at))
        for index in range(len(commits), end):
            commits.append(at-sent[index])
            waits.append(row["read_s"]-at)
            if history+index == p95["offset"]:
                p95.update(send_to_commit_s=commits[-1], commit_to_project_s=row["project_start_s"]-at)
        last = at
    if len(commits) != len(sent):
        raise ValueError("Missing Lambda live offsets")
    return dict(cuts=cuts, send_to_commit_s=quantiles(commits), commit_to_read_s=quantiles(waits))


def breakdown(record):
    sent = record["timing"]["sent_s"]
    rows = record["publications"]
    history = rows[-1]["end"] - len(sent)
    visible = []
    cuts = []
    previous = record["start_s"]
    for row in rows:
        project, poll, read = (row[k] for k in ("project_start_s", "read_started_s", "read_s"))
        if not previous <= project <= poll <= read or not math.isfinite(read):
            raise ValueError("Invalid dashboard phase ordering")
        end = row["end"] - history
        if not len(visible) <= end <= len(sent) or not row["verified"]:
            raise ValueError("Invalid dashboard watermark")
        cut = dict(end=row["end"], live=end-len(visible), reused=row["reused"],
                   project_to_poll_s=poll-project, dashboard_read_s=read-poll)
        cuts.append(cut)
        for index in range(len(visible), end):
            if not record["start_s"] <= sent[index] <= project:
                raise ValueError("Send outside observed interval")
            visible.append(dict(offset=history+index, end=row["end"], total_s=read-sent[index],
                                send_to_project_s=project-sent[index],
                                project_to_poll_s=cut["project_to_poll_s"],
                                dashboard_read_s=cut["dashboard_read_s"]))
        previous = read
    if not visible or len(visible) != len(sent):
        raise ValueError("Incomplete timing coverage")
    visible.sort(key=lambda item: item["total_s"])
    p95 = visible[math.ceil(len(sent)*0.95)-1]
    if p95["total_s"] != record["timing"]["live_send_to_visible_s"]["p95"]:
        raise ValueError("Different p95 than replay clock")
    result = dict(cuts=cuts, p95_observation=p95)
    if record["strategy"] == "lambda":
        result["speed"] = speed_delays(record, history, p95)
    return result


def publication_audit(record):
    """Check reuse within a run. Physical DuckDB bytes may differ across runs."""
    rows = record["publications"]
    if (not rows or record["receipts"] != len(rows)
            or record["final_answer_sha256"] != rows[-1]["answer_sha256"]):
        raise ValueError("Inconsistent final dashboard receipt")
    overlap = record["profile"] == "overlap"
    expected = {"unchanged" if overlap else "inserted": 1000}
    if record["observed_messages"] != 1000 or record["facts"]["statuses"] != expected:
        raise ValueError("Unexpected live message outcomes")
    checksums = []
    for i, row in enumerate(rows):
        shared = overlap and i > 0
        if (row["reused"] is not shared or not re.fullmatch("[0-9a-f]{64}",row["gold_sha256"])
                or (shared and any(row[k] != rows[0][k] for k in
                                   ("gold_sha256","keys_sha256","answer_sha256","counts")))):
            raise ValueError("Invalid Gold reuse evidence")
        checksums.append(row["gold_sha256"])
    return dict(outcomes=expected, gold_sha256=checksums,
                reused=sum(row["reused"] for row in rows), final_answer_sha256=record["final_answer_sha256"])


def report(exp, queue):
    validated = compare(exp, queue)
    steps = json.loads((exp/(queue+".json")).read_bytes())["steps"]
    trials = {}
    for name, trial in validated["trials"].items():
        path = Path(steps[name]["evidence"]["path"])
        raw = path.read_bytes()
        if sha256(raw).hexdigest() != trial["proof"]:
            raise ValueError("Mixed trial changed after verification")
        record = json.loads(raw)
        trials[name] = dict(proof=trial["proof"], **publication_audit(record), **breakdown(record))
    return dict(trials=trials, ranking_eligible=False,
                scope="One observed offset at nearest-rank p95 per trial. Project to poll includes "
                      "publication and polling delay. Read includes pointer access and data load only.")


if __name__ == "__main__":
    print(json.dumps(report(current(sys.argv[1]).resolve(),sys.argv[2]),indent=2,allow_nan=False))
