"""P6 dashboard reader polling a private immutable generation pointer."""
from threading import Condition, Event, Thread
from time import perf_counter


def verify_view(view, answer):
    import pandas as pd

    def rows(frame, columns):
        return [[None if pd.isna(x) else x for x in row]
                for row in frame[columns.split()].itertuples(index=False, name=None)]

    events = view["events"]
    if events.event_id.duplicated().any():
        raise ValueError("Duplicate event identifier")
    anchors = events.set_index("event_id").anchor_article_key
    links = view["links"].copy()
    links["anchor_article_key"] = links.event_id.map(anchors)
    if links.anchor_article_key.isna().any():
        raise ValueError("Dangling dashboard link")
    actual = {
        "events": rows(events, "anchor_article_key province district total_fatalities total_injuries article_count"),
        "articles": rows(view["articles"], "article_key title fatalities injuries"),
        "links": rows(links, "article_key anchor_article_key decision"),
        "reviews": rows(view["reviews"], "article_key reasons"),
    }
    for name, received in actual.items():
        if sorted(received, key=lambda r:r[0]) != answer[name]:
            raise ValueError("Dashboard diverged from Gold: "+name)


class DashboardReader:
    """Single reader. The writer waits for an observed generation before superseding it."""

    def __init__(self, source, interval=0.1, reader=None):
        if reader is None:
            from dashboard.data import read_dashboard_database
            reader = read_dashboard_database
        self.source = source
        self.reader = reader
        self.interval = interval
        self.ready = Condition()
        self.done = Event()
        self.worker = Thread(target=self._poll, name="p6-dashboard")
        self.failure = None
        self.receipts = {}

    def _poll(self):
        previous = None
        try:
            while not self.done.is_set():
                started = perf_counter()
                active = self.source.current()
                if active is not None:
                    key = active["id"]
                    if key != previous and (key in self.receipts or active["parent"] != previous):
                        raise ValueError("Skipped or regressed dashboard generation")
                    if "gold.duckdb" not in active["files"]:
                        raise ValueError("Unsealed Gold file")
                    view = self.reader(self.source.root/key/"gold.duckdb")
                    at = perf_counter()
                    verify_view(view, active["answer"])
                    with self.ready:
                        receipt = self.receipts.setdefault(key, dict(
                            id=key, end=active["end"], version=active["version"],
                            read_s=at, read_started_s=started, verified=True, reads=0))
                        receipt["reads"] += 1
                        receipt["last_read_s"] = at
                        previous = key
                        self.ready.notify_all()
                elif previous is not None:
                    raise ValueError("Dashboard pointer disappeared")
                self.done.wait(self.interval)
        except BaseException as exc:
            with self.ready:
                self.failure = exc
                self.ready.notify_all()

    def __enter__(self):
        self.worker.start()
        return self

    def wait(self, key, timeout=60):
        with self.ready:
            if not self.ready.wait_for(lambda: self.failure or key in self.receipts, timeout):
                raise TimeoutError("Dashboard did not observe "+key)
            if self.failure:
                raise RuntimeError("Dashboard validation failed") from self.failure
            return self.receipts[key].copy()

    def __exit__(self, exc_type, exc, tb):
        self.done.set()
        self.worker.join()
        if self.failure and exc is None:
            raise RuntimeError("Dashboard validation failed") from self.failure
