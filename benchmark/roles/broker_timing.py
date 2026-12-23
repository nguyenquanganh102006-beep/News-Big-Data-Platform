"""Observe committed offsets without changing the journal or ACK policy."""
from bisect import bisect_right
import math
import time


def quantiles(values):
    values = sorted(values)
    if not values or any(not math.isfinite(v) or v < 0 for v in values):
        raise ValueError("Invalid broker timing samples")
    return {"n": len(values), **{f"p{p}": values[math.ceil(len(values)*p/100)-1]
                                  for p in (50, 95, 99)}, "max": values[-1]}


class JournalClock:
    """State.ingest returns only after the DuckDB COMMIT succeeds."""
    def __init__(self, ingest, topic, clock=time.perf_counter):
        self.ingest, self.topic, self.clock = ingest, topic, clock
        self.batches = []
        self.next_offset = 0

    def __call__(self, records):
        result = self.ingest(records)
        committed_at = self.clock()
        if not records or result["received"] != len(records):
            raise ValueError("Committed batch cardinality mismatch")
        for offset, record in enumerate(records, self.next_offset):
            if (record.topic, record.partition, record.offset) != (self.topic, 0, offset):
                raise ValueError("Unexpected journal offset")
        self.next_offset += len(records)
        self.batches.append((self.next_offset, committed_at))
        return result


def metrics(sent, batches, start, rate=None):
    if not sent or sorted(sent) != sent or sent[0] < start or not math.isfinite(start):
        raise ValueError("Invalid producer timestamps")
    if rate is not None and (not math.isfinite(rate) or rate <= 0):
        raise ValueError("Invalid producer rate")
    previous, last, peak = 0, start, 0
    latencies = []
    for stop, stamp in batches:
        if type(stop) is not int or not previous < stop <= len(sent) or stamp < last:
            raise ValueError("Invalid committed offset or timestamp")
        # Producer attempts issued up to this commit, including the batch just committed.
        peak = max(peak, bisect_right(sent, stamp) - previous)
        latencies.extend(stamp - sent[i] for i in range(previous, stop))
        previous, last = stop, stamp
    if previous != len(sent):
        raise ValueError("Uncommitted messages")
    result = dict(send_to_journal_s=quantiles(latencies), commits=len(batches),
                  peak_attempted_uncommitted=peak, tail_after_last_send_s=last-sent[-1])
    if rate is not None:
        delay = [stamp-(start+i/rate) for i, stamp in enumerate(sent)]
        result.update(producer_lateness_s=quantiles(delay),
                      scheduled_to_journal_s=quantiles(latency+d for latency, d in zip(latencies, delay)))
    return result
