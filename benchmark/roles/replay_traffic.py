"""P6 concurrent W3 replay and W1 arrivals on an independent monotonic schedule."""
from contextlib import contextmanager
from math import isfinite
from threading import Condition, Event, Thread
from time import perf_counter

from replay_inputs import HISTORY, TRAFFIC, iter_input
from replay_clock import summarize


class Traffic:
    """A bounded append-only tail. Readers have independent exclusive offsets."""

    def __init__(self, exp, report, profile, rate=5):
        expected = report["profiles"][profile]
        self.end = expected["messages"]
        self.boundary = self.end - report["live_rows"]
        self.new = expected["new_keys"]
        if not isfinite(rate) or rate <= 0 or not 0 < self.boundary < self.end:
            raise ValueError("Invalid traffic shape")
        self.rate = rate
        self._input = exp, report, profile
        # Only W1 is preloaded. No W3 parsing or model work outside the timed interval.
        self._live = tuple(row for _, block in iter_input(*self._input, only=TRAFFIC)
                           for row in block)
        if [r.offset for r in self._live] != list(range(self.boundary, self.end)):
            raise ValueError("Invalid live offsets")
        self._ready = Condition()
        self._stop = Event()
        self._sent = []
        self._error = None
        self.start = None
        self.history_finished = None

    def _send(self):
        try:
            for index in range(len(self._live)):
                deadline = self.start + index / self.rate
                if self._stop.wait(max(0, deadline - perf_counter())):
                    break
                with self._ready:
                    self._sent.append(perf_counter())
                    self._ready.notify_all()
        except BaseException as error:
            with self._ready:
                self._error = error
                self._ready.notify_all()

    @contextmanager
    def running(self):
        if self.start is not None:
            raise RuntimeError("Use a fresh clock per trial")
        worker = Thread(target=self._send, name="p6-live")
        self.start = perf_counter()
        worker.start()
        try:
            yield self
        finally:
            self._stop.set()
            with self._ready:
                self._ready.notify_all()
            worker.join()

    def history(self):
        if self.start is None or self._stop.is_set() or self.history_finished is not None:
            raise RuntimeError("History must run inside the trial")
        for _, block in iter_input(*self._input, only=HISTORY):
            yield block
        self.history_finished = perf_counter()

    def read(self, offset, limit=512, wait=True):
        """Wait only for the first unseen arrival, then take the available prefix."""
        if self.start is None or not self.boundary <= offset <= self.end or limit < 1:
            raise ValueError("Invalid tail read")
        i = offset - self.boundary
        with self._ready:
            if wait and offset < self.end:
                self._ready.wait_for(lambda: len(self._sent) > i or self._error or self._stop.is_set())
            if self._error:
                raise RuntimeError("Live sender failed") from self._error
            return self._live[i:min(i+limit, len(self._sent))]

    def ordered_blocks(self):
        """Single log reader for replay engines. The speed lane may read independently."""
        for block in self.history():
            yield HISTORY, block
        offset = self.boundary
        while offset < self.end:
            block = self.read(offset)
            if not block:
                raise RuntimeError("Truncated live traffic")
            yield TRAFFIC, list(block)
            offset += len(block)

    def arrivals(self):
        with self._ready:
            sent = self._sent.copy()
        if len(sent) != len(self._live) or self.history_finished is None or sent[0] > self.history_finished:
            raise ValueError("Incomplete traffic or no live arrival during history replay")
        return sent

    def metrics(self, publications):
        sent = self.arrivals()
        if any(p["end"] >= self.boundary and p["read_s"] < self.history_finished
               for p in publications):
            raise ValueError("History published before input was consumed")
        result = summarize(self.boundary, len(self._live), self.start, sent,
                           publications, self.rate, self.new)
        result["sends_during_history_input"] = sum(t <= self.history_finished for t in sent)
        result["sent_s"] = sent
        return result
