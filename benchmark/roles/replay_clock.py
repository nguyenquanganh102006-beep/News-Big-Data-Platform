"""W3 + W1 latencies measured on a single monotonic clock, from actual sends to serving reads."""
from bisect import bisect_right
import math
from broker_timing import quantiles


def summarize(history, live, start, sent, publications, rate, expected_new):
    if history < 1 or live < 1 or rate <= 0 or len(sent) != live:
        raise ValueError("Invalid replay workload")
    if (not all(math.isfinite(t) for t in [start, *sent, rate]) or
            sorted(sent) != sent or sent[0] < start or expected_new not in (0, live)):
        raise ValueError("Invalid clock or overlap control")
    if not publications:
        raise ValueError("Missing serving observations")
    ready = []
    previous_time = start
    watermark = 0
    reached_history = None
    # Watermarks are exclusive. A visible repeated payload still needs a new
    # serving receipt proving that the relevant live offset has been accounted for.
    for item in publications:
        end, at = item["end"], item["read_s"]
        if not item["verified"] or not math.isfinite(at) or at < previous_time:
            raise ValueError("Unverified or out-of-order serving read")
        if type(end) is not int or not watermark <= end <= history+live:
            raise ValueError("Watermark regression or overrun")
        completed = max(0, end-history)
        if completed and sent[completed-1] > at:
            raise ValueError("Visible before send")
        if item["new_live_keys"] != min(completed, expected_new):
            raise ValueError("Unexpected number of live articles")
        if end >= history and reached_history is None:
            reached_history = at
        ready.extend([at]*(completed-len(ready)))
        previous_time, watermark = at, end
    if len(ready) != live:
        raise ValueError("Serving watermark has not caught up")
    delay = [r-s for r,s in zip(ready, sent)]
    peak = max(i+1-bisect_right(ready, s, 0, i+1) for i,s in enumerate(sent))
    lag = [s-start-i/rate for i,s in enumerate(sent)]
    if min(lag) < -0.001:
        raise ValueError("Unexpected early send")
    return dict(live_send_to_visible_s=quantiles(delay), offered_schedule_lag_s=quantiles(max(0,x) for x in lag),
                above_60s=sum(x>60 for x in delay), peak_pending=peak,
                history_visible_s=reached_history-start, last_live_visible_s=ready[-1]-start,
                drain_s=ready[-1]-sent[-1], sends_during_history=bisect_right(sent, reached_history),
                active_s=previous_time-start, live_new_keys=expected_new)
