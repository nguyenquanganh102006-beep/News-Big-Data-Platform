"""Phase 3 extension, locked B7 rules for all engines and rates.

Time zero is the first release. Each 10 s bucket is [start, end), followed
by separate drain buckets. Lag is released minus durably completed messages
(including those awaiting a broker ACK), not Kafka group offset lag.
Use least-squares slope of time-weighted 10 s lag means, avoiding aliasing
at Spark trigger boundaries. Rates are articles/s. CPU is % of cgroup quota,
RAM is working set MiB, timestamps/durations in seconds, latency in ms.

Gate producer on all expected sends and ACKs, both release cadence and
ACKs within the window within 2% of target, plus P95 absolute scheduling
error <= half the send period capped at 100 ms. A missed gate invalidates
the run. The supervisor must also override classification to Failed for
exceptions, timeout, OOM, missing output or a failed correctness audit.
Stable needs >=98% of target over the final 80%, lag slope <=1% of
target and <=3 seconds of work outstanding at stop. Saturated needs both
<90% throughput and >5% lag slope. Other drained cases are Backlogged.
Fail the stability gate on RAM pressure if mean working set rises by
>=512 MiB from first to last 30 s and the latter exceeds 90% of 5 GiB.
This conservative flag does not diagnose a leak.
"""
from bisect import bisect_left, bisect_right
from itertools import pairwise
from statistics import linear_regression, mean
from time import monotonic, time

from phase3.analysis import percentile
from phase3.metrics import Monitor, _sample


BUCKET = 10
RATE_TOLERANCE = .02


def _rate(stamps):
    return (len(stamps)-1)/(stamps[-1]-stamps[0]) if len(stamps)>1 and stamps[-1]>stamps[0] else None


def _size(paths):
    total = 0
    try:
        for path in paths:
            try:
                if path.is_file() and not path.name.startswith("."):
                    total += path.stat().st_size
            except FileNotFoundError:
                continue
    except FileNotFoundError:  # Flink can retire a checkpoint while walking it.
        return None
    return total


def _classify(result, rate, complete):
    if not complete or not result["producer_ok"] or result["memory_pressure"]:
        return "Failed"
    throughput = result["steady_throughput"] / rate
    slope = result["lag_growth"]
    if slope is None:
        return None  # short smoke test with fewer than two full intervals
    if throughput >= .98 and slope <= .01*rate and result["lag_at_stop"] <= 3*rate:
        return "Stable"
    if throughput < .90 and slope > .05*rate:
        return "Saturated"
    return "Backlogged"


class LoadMonitor(Monitor):
    """Same cgroup measurements as B0–B6 with additional local file snapshots."""

    def __init__(self, directory, checkpoint, begin):
        self.directory = directory
        self.checkpoint = checkpoint
        self.begin = begin
        self.epoch = time() - monotonic()
        self.sizes = []
        self._snapshot()
        super().__init__()

    def _snapshot(self):
        # Includes DuckDB WAL during the run. Keep the checkpoint separately.
        db = _size(self.directory.glob("state.duckdb*"))
        cp = _size(self.checkpoint.rglob("*"))
        self.sizes.append((monotonic()+self.epoch, db, cp))

    def _loop(self):
        while not self.stop.wait(self.interval):
            self.points.append(_sample())
            if self.points[-1][0]+self.epoch >= self.sizes[-1][0]+1:
                self._snapshot()

    def finish(self):
        self.resources = super().finish()
        self._snapshot()
        return self.resources

    def _bucket_resources(self, start, stop):
        # Clip each sample span to the bucket and linearly interpolate RAM.
        cpu = ram = elapsed = 0
        for (a,ca,ra), (b,cb,rb) in pairwise(self.points):
            lo,hi = max(a,start-self.epoch),min(b,stop-self.epoch)
            if hi <= lo:
                continue
            elapsed += hi-lo
            cpu += (cb-ca)*(hi-lo)/(b-a)
            ram += (ra + (rb-ra)*((lo+hi)/2-a)/(b-a))*(hi-lo)
        _, db, cp = min(self.sizes, key=lambda s: abs(s[0]-stop))
        return dict(cpu=100*cpu/(elapsed*self.cores) if elapsed else None,
                    ram=ram/elapsed if elapsed else None, state_bytes=db, checkpoint_bytes=cp)

    def analyze(self, messages, pairs, rate, duration):
        """Pass epoch send/ACK pairs, worker records and B7 seconds (None for B4)."""
        sent = [s for s,_ in pairs]
        ack = sorted(a for _,a in pairs if a is not None)
        ack_ms = [(a-s)*1000 for s,a in pairs if a is not None]
        start = sent[0] if sent else self.begin
        ordered = sorted(messages, key=lambda m:m["end"])
        ends = [m["end"] for m in ordered]
        last = ends[-1] if ends else start
        stop = start+duration if duration else max(last, start)
        total = max(stop,last)-start
        # Accumulate exact lag integrals alongside release/completion peaks.
        timeline = sorted([(t,1) for t in sent]+[(t,-1) for t in ends])
        stamp, lag, area, peak = start, 0, 0., 0
        rows, drain = [], []
        pos = 0
        left = start
        while left < max(stop,last):
            # A final completion is included in the last drain/B4 bucket.
            draining = left >= stop
            right = min(left+BUCKET, last if draining else stop)
            final = right == last and (draining or duration is None)
            before = area
            while pos < len(timeline):
                t,delta = timeline[pos]
                if t > right or (t == right and not final):
                    break
                area += (t-stamp)*lag
                stamp,lag = t,lag+delta
                peak = max(peak,lag)
                pos += 1
            area += (right-stamp)*lag
            stamp = right
            end_idx = (bisect_right if final else bisect_left)(ends,right)
            batch = ordered[bisect_left(ends,left):end_idx]
            span = right-left
            bucket = dict(seconds=right-start, span=span, count=len(batch),
                          throughput=len(batch)/span, lag=lag, mean_lag=(area-before)/span,
                          latency_p95=percentile([m["latency"] for m in batch],95),
                          **self._bucket_resources(left,right))
            (drain if draining else rows).append(bucket)
            left = right

        complete = len(ends) == len(sent)
        drain_time = max(0,last-stop) if duration else last-sent[-1] if sent else None
        result = dict(intervals=rows, drain_intervals=drain, classification=None,
                      producer_ok=None, producer_errors=len(sent)-len(ack),
                      achieved_input_rate=_rate(sent), acknowledged_rate=_rate(ack),
                      ack_latency_p50=percentile(ack_ms,50), ack_latency_p95=percentile(ack_ms,95),
                      ack_latency_max=max(ack_ms,default=None),
                      latency_max=max((m["latency"] for m in messages), default=None),
                      overall_throughput=len(ends)/total if total else None,
                      cpu_per_article=self.resources["cpu_seconds"]/len(ends) if ends else None,
                      state_initial_bytes=self.sizes[0][1], state_final_bytes=self.sizes[-1][1],
                      checkpoint_initial_bytes=self.sizes[0][2], checkpoint_final_bytes=self.sizes[-1][2],
                      checkpoint_peak_bytes=max((s[2] for s in self.sizes if s[2] is not None), default=None),
                      lag_peak=peak, lag_at_stop=rows[-1]["lag"] if rows else None,
                      measurement_throughput=None, lag_growth=None,
                      backlog_drain_time=drain_time if complete else None)
        if duration is None:
            return result
        expected = round(duration*rate)
        errors = [1000*abs(t-(start+i/rate)) for i,t in enumerate(sent)]
        full = [r for r in rows if r["span"] == BUCKET]
        steady_start = start+.2*duration
        capacity = (bisect_left(ends,stop)-bisect_left(ends,steady_start))/(duration*.8)
        acks_in_window = bisect_left(ack,stop)/duration
        actual = result["achieved_input_rate"]
        p95 = percentile(errors,95)
        producer_ok = (len(sent)==len(ack)==expected and actual is not None
                       and abs(actual/rate-1)<=RATE_TOLERANCE and abs(acks_in_window/rate-1)<=RATE_TOLERANCE
                       and p95 <= min(100,500/rate))
        slope = (linear_regression([r["seconds"] for r in full], [r["mean_lag"] for r in full]).slope
                 if len(full)>=2 else None)
        pressure = False
        if len(full)>=6 and all(r["ram"] is not None for r in full):
            end_ram = mean(r["ram"] for r in full[-3:])
            pressure = end_ram > .9*5120 and end_ram-mean(r["ram"] for r in full[:3]) >= 512
        result.update(producer_ok=producer_ok, achievement_ratio=actual/rate if actual else None,
                      sent_window_rate=bisect_left(sent,stop)/duration,
                      time_to_zero_lag=drain_time if complete else None,
                      acknowledged_window_rate=acks_in_window, scheduling_delay_p95=p95,
                      scheduling_delay_max=max(errors, default=None),
                      scheduling_delay_p50=percentile(errors,50),
                      measurement_throughput=bisect_left(ends,stop)/duration,
                      max_observed_throughput=max((r["throughput"] for r in full),default=None),
                      steady_throughput=capacity, lag_growth=slope, memory_pressure=pressure)
        result["classification"] = _classify(result,rate,len(ends)==expected)
        return result
