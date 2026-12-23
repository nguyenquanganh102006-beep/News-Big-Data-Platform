"""Split scheduled work into producer delay and time until dashboard publication."""
from bisect import bisect_right
import json
import math
import re
from statistics import median
import sys

from broker_report import report
from broker_series import WORKLOADS
from broker_timing import quantiles
from experiment import atomic_json, current, digest


def analyze(rows, publications, timing, rate):
    start, sent = timing["start"], timing["sent"]
    n = len(sent)
    if not n or len(rows) != n or len({r["article_key"] for r in rows}) != n:
        raise ValueError("Missing or repeated article")
    schedule = [start+i/rate for i in range(n)]
    ready = [r["ready"] for r in rows]
    if sent != sorted(sent) or ready != sorted(ready):
        raise ValueError("Expected ordered send and publication")
    for i, row in enumerate(rows):
        if (row["scheduled"] != schedule[i] or row["sent"] != sent[i]
                or not schedule[i] <= sent[i] <= ready[i] or not math.isfinite(ready[i])):
            raise ValueError("Invalid visibility timeline")
    previous = start
    for pub in publications:
        at = pub["at"]
        if not previous <= at or bisect_right(ready, at) != pub["rows"]:
            raise ValueError("Published row count mismatch")
        previous = at
    if not set(ready) <= {p["at"] for p in publications}:
        raise ValueError("Unknown publication")

    def peak(arrivals, departures):
        return max(i+1-bisect_right(departures, at) for i, at in enumerate(arrivals))

    # The target window is half-open. A send exactly on its end misses it.
    end = start+n/rate
    attempted = sum(t < end for t in sent)
    visible = sum(t < end for t in ready)
    return dict(unsent_at_end=n-attempted, awaiting_publication_at_end=attempted-visible,
                published_at_end=visible, peak_unsent=peak(schedule, sent),
                peak_awaiting_publication=peak(sent, ready), peak_total=peak(schedule, ready),
                tail_s=max(0, ready[-1]-end),
                scheduled_to_publication_s=quantiles(t-s for t,s in zip(ready,schedule)))


def summarize(exp, queue, workload):
    mode, dataset, count, rate = WORKLOADS[workload]
    if mode != "live" or not re.fullmatch(rf"p4_{workload}_n5_v[0-9]+", queue):
        raise ValueError("Requires a fixed rate")
    verified = report(exp, queue, workload)
    by_backend = {}
    for backend, trials in verified["trials"].items():
        samples = []
        for trial in trials:
            home = exp/"runs"/trial["trial"]
            files = [home/(name+".json") for name in ("message_visibility","publications","journal_timing")]
            values = analyze(*(json.loads(f.read_bytes()) for f in files), rate)
            if values["scheduled_to_publication_s"]["n"] != count:
                raise ValueError("Incomplete load")
            samples.append(dict(**values, trial=home.name, hashes={f.name:digest(f) for f in files}))
        fields = ("unsent_at_end","awaiting_publication_at_end","published_at_end","tail_s","peak_total")
        by_backend[backend] = dict(trials=samples, medians={k:median(s[k] for s in samples) for k in fields})
    return dict(queue=queue, dataset=dataset, rate=rate, window_s=count/rate, by_backend=by_backend,
                legacy_timeout=verified.get("legacy_timeout"),
                separate_control=verified.get("separate_control"),
                plan_sha256=verified["plan_sha256"], status="passed",
                scope="Producer attempt to first catalog publication. Excludes browser refresh.")


if __name__ == "__main__":
    exp = current(sys.argv[1]).resolve()
    queue, workload = sys.argv[2:4]
    result = summarize(exp, queue, workload)
    target = exp/"broker_lag"/queue
    target.mkdir(parents=True, exist_ok=False)
    atomic_json(target/"lag.json", result)
