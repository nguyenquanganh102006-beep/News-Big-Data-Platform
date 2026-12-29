"""Additional probes only inside extension worker processes."""
from datetime import timedelta
from pathlib import Path
import sys
import time

from phase3 import pipeline, worker


class ObservedSink(pipeline.Sink):
    def __init__(self, directory, n):
        super().__init__(directory,n)
        self.steps = []
        self.active = {}
        self.initial = self.db.execute("SELECT count(*) FROM canonical_events").fetchone()[0]
        self.assigned = self.db.execute("SELECT count(*) FROM canonical_event_articles").fetchone()[0]

    def accept(self, obj, hook):
        from fastembed import TextEmbedding
        classify = pipeline.cd.detect_duplicate_articles
        guards = pipeline.scope["guards"]
        embed = TextEmbedding.embed
        row = obj["row"]
        extra = dict(dense_calls=0,dense_chunks=0,dense_ms=0.,tfidf_rows=0,
                     skipped=row["accident_label"]!="accident")
        def timed_guard(items,languages):
            extra["active_l1"] = len(items)-1
            return guards(items,languages)
        def timed_decision(frame):
            start = time.perf_counter()
            extra["tfidf_rows"] = frame.height
            result = classify(frame)
            extra["l1_decision"] = (time.perf_counter()-start)*1000
            return result
        def timed_embed(model,chunks,*args,**kwargs):
            start = time.perf_counter()
            extra["dense_calls"] += 1
            extra["dense_chunks"] += len(chunks)
            yield from embed(model,chunks,*args,**kwargs)
            extra["dense_ms"] += (time.perf_counter()-start)*1000

        # The writer is serial. Do not change any guard, candidate or score.
        pipeline.cd.detect_duplicate_articles = timed_decision
        pipeline.scope["guards"] = timed_guard
        TextEmbedding.embed = timed_embed
        try:
            m = super().accept(obj,hook)
        finally:
            pipeline.cd.detect_duplicate_articles = classify
            pipeline.scope["guards"] = guards
            TextEmbedding.embed = embed
        if m.get("replay"):
            raise ValueError("unexpected replay on fresh extension topic")
        extra.update(duplicate=row["is_duplicate"],
                     entered_l2=not (extra["skipped"] or row["is_duplicate"]),
                     l1_lookup=m["l1"]-extra["l1_decision"])
        self.steps.append((obj["message_id"],pipeline.cd._utc(row["pub_date"])))
        return dict(m,**extra)

    def audit(self):
        report = super().audit()
        # A2 appends events and keeps their anchor. Count time-eligible events
        # before each arrival offline, without extra queries on the hot path.
        anchors = self.db.execute("SELECT anchor_article_key,anchor_published_at FROM canonical_events").fetchall()
        arrival = {key:i for i,(key,_) in enumerate(self.steps)}
        indexed = [(arrival.get(key,-1),pipeline.cd._utc(stamp)) for key,stamp in anchors]
        if sum(i<0 for i,_ in indexed)!=self.initial:
            raise RuntimeError("Unexpected anchor changes")
        report["activity"] = [
            [sum(j<i and stamp-timedelta(hours=4)<=t<=stamp for j,t in indexed),
             sum(j<i for j,t in indexed)] for i,(_,stamp) in enumerate(self.steps)]
        report["new_events"] = len(anchors)-self.initial
        report["linked"] = report["counts"]["assigned"]-self.assigned-report["new_events"]
        return report


if __name__=="__main__":
    worker.Sink = ObservedSink
    worker.run(Path(sys.argv[1]),*sys.argv[2:])
