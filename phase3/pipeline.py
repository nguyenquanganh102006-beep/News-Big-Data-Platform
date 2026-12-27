"""Common controlled state, A2 extraction, causal L1 and four-hour Gold updates."""
import json
import shutil
import time
from datetime import timedelta
from pathlib import Path

import polars as pl
from a2 import gold
from a2.processing import process_rows, review_annotations
from a2.state import CORE, clean_article, normalize_article, signature
from batch.repository import CanonicalRepository
from events.adapter import prepare_article
from events.similarity import _DENSE_CACHE
from preprocessors import content_dedup as cd
from scripts.phase2_features import SOURCE, FIELDS, features
from scripts.phase2_storage import Store, silver_bytes
from scripts.phase2_correctness import _gold, digest

ROOT = Path("/work")
CLOCK = time.perf_counter
FIELDS_RAW = (*CORE, "article_key", "normalized_url", "language", "input_fingerprint")
# Reuse the exact blocking predicate before allocating a TF-IDF matrix.
scope = vars(cd).copy()
exec("def guards(items, languages):\n    structured={}\n    " + ", ".join(FIELDS)
     + "=zip(*items)\n" + SOURCE[SOURCE.index("    def signature"):SOURCE.index("    dates =")]
     + "    return any(s==signatures[-1] and compatible(-1,i) for i,s in enumerate(signatures[:-1]))", scope)


def normalized(raw):
    raw = dict(raw)
    for name in ("description", "content", "pub_date"):
        raw[name] = str(raw.get(name) or "")
    clean = clean_article(normalize_article(raw))
    clean["pub_date"] = clean["pub_date"].isoformat()
    clean["input_fingerprint"] = signature(clean)
    return {k: clean.get(k) for k in FIELDS_RAW}


def enrich(frame):
    return process_rows(frame, ROOT, annotations(), False, {}).with_columns(
        pl.col("normalized_url").alias("url"), pl.col("location_text").alias("location"),
        pl.col("evidence_json").alias("extraction_evidence"),
        pl.col("pub_date").str.to_datetime(time_zone="UTC").alias("published_at"))


@gold.lru_cache(None)
def annotations():
    return json.loads((ROOT / "annotations.json").read_text())


def prepare(payload):
    obj = json.loads(payload)
    start = time.time()
    raw = normalized(obj.pop("payload"))
    if raw["article_key"] != obj["article_id"]:
        raise ValueError("article key changed")
    middle = time.time()
    row = enrich(pl.DataFrame([raw])).row(0, named=True)
    obj.update(row=row, start=start, preprocess=(middle-start)*1000, feature=(time.time()-middle)*1000)
    return json.dumps(obj, default=lambda x: x.isoformat()).encode()


def build():
    corpus = json.loads((ROOT / "corpus.json").read_text())
    keys = {item["article_key"] for group in corpus.values() for item in group}
    (ROOT / "annotations.json").write_text(json.dumps(
        {k:v for k,v in review_annotations().items() if k in keys}))
    for n in (0, 50, 400, 800):
        base = ROOT / f"history{n}.duckdb"
        if base.exists():
            continue
        rows = [normalized(r["article"]) for r in corpus["history"][800-n:]]
        sample = rows or [normalized(corpus["pilot"][0]["article"])]
        frame = enrich(cd.detect_duplicate_articles(pl.DataFrame(sample))).head(n)
        tmp = base.with_suffix(".building")
        if tmp.exists():
            raise RuntimeError(f"Inspect interrupted build {tmp}")
        counts = gold.apply_gold(tmp, frame, 72, {}, reconcile=True)
        with gold.duckdb.connect(str(tmp)) as db:
            db.execute("CREATE TABLE receipts(id VARCHAR PRIMARY KEY, payload VARCHAR, path VARCHAR, checksum VARCHAR)")
            db.execute("CREATE TABLE context(payload VARCHAR)")
            if rows:
                db.executemany("INSERT INTO context VALUES (?)", [(json.dumps(r),) for r in rows])
        tmp.rename(base)
        print(n, counts, base.stat().st_size, flush=True)


def entry(row):
    raw = {k:row[k] for k in FIELDS_RAW}
    return cd._utc(row["pub_date"]), raw, features(tuple(row[k] for k in ("title","description","content")))


def tag(history, row):
    current = entry(row)
    stamp = current[0]
    items = [r for r in history if stamp - timedelta(hours=24) <= r[0] <= stamp] + [current]
    if not scope["guards"]([r[2] for r in items], [r[1]["language"] for r in items]):
        items = [current]
    result = cd.detect_duplicate_articles(pl.DataFrame([r[1] for r in items]))
    row.update(result.select(list(cd.RESULT_COLUMNS)).row(-1, named=True))
    return current


class Sink:
    def __init__(self, directory, n):
        gold.text_model.cache_clear()
        _DENSE_CACHE.clear()
        path = directory / "state.duckdb"
        if not path.exists():
            shutil.copyfile(ROOT / f"history{n}.duckdb", directory / "initial")
            (directory / "initial").rename(path)
        self.repo = CanonicalRepository(path)
        self.db = self.repo.connection.raw
        self.db.execute("SET threads=2")
        self.history = [entry(json.loads(r[0])) for r in self.db.execute(
            "SELECT payload FROM context UNION ALL SELECT payload FROM receipts").fetchall()]
        self.store = Store("phase3")
        self.store.base = "/phase3/" + directory.name
        original = self.repo.find_candidates

        def timed(*args):
            start = CLOCK()
            result = original(*args)
            self.metrics.update(candidate=(CLOCK()-start)*1000, candidates=len(result))
            return result
        self.repo.find_candidates = timed
        for name in ("save_review", "save_assignment", "refresh_event", "insert_article"):
            setattr(self.repo, name, self.measure(getattr(self.repo, name)))

    def measure(self, fn):
        def timed(*args):
            start = CLOCK()
            result = fn(*args)
            self.metrics["update"] = (self.metrics["update"] or 0) + (CLOCK()-start)*1000
            return result
        return timed

    def accept(self, obj, hook):
        row, key = obj["row"], obj["message_id"]
        self.metrics = m = dict.fromkeys("candidate candidates update l1 l2 write commit".split())
        if self.db.execute("SELECT 1 FROM receipts WHERE id=?", [key]).fetchone():
            return dict(m, replay=True)
        start = CLOCK()
        current = tag(self.history, row)
        m["l1"] = (CLOCK()-start)*1000
        self.db.execute("BEGIN")
        try:
            if not row["is_duplicate"] and row["accident_label"] == "accident":
                start = CLOCK()
                gold.match(self.repo, [prepare_article(row,key)], 4, {}, {})
                m["l2"] = (CLOCK()-start)*1000 - (m["candidate"] or 0) - (m["update"] or 0)
            start = CLOCK()
            name = current[0].strftime("silver/stream/day=%Y-%m-%d/hour=%H/") + key + ".orc"
            frame = pl.DataFrame([row],infer_schema_length=None)
            blob = silver_bytes(frame.with_columns([
                pl.col(k).cast(pl.List(pl.String)) for k,t in frame.schema.items() if t==pl.List(pl.Null)]))
            hook("before")
            self.store._transfer(name,blob)
            self.db.execute("INSERT INTO receipts VALUES (?,?,?,?)",
                            [key,json.dumps(row,sort_keys=True),name,self.store.hashes[name].hex()])
            m["write"] = (CLOCK()-start)*1000

            start = CLOCK()
            self.db.execute("COMMIT")
            m["commit"] = (CLOCK()-start)*1000
        except BaseException:
            self.db.execute("ROLLBACK")
            raise
        hook("after")
        self.history.append(current)
        return m

    def audit(self):
        counts, checks, hashes, keys = _gold(self.db)
        rows = self.db.execute("SELECT id,payload,path,checksum FROM receipts").fetchall()
        for _,_,name,checksum in rows:
            self.store.hashes[name] = bytes.fromhex(checksum)
            self.store._transfer(name)
        values = [json.loads(row[1]) for row in rows]
        hashes["silver"] = digest(values)
        checks["gold_input"] = all((v["article_key"] in keys) ==
            (v["accident_label"]=="accident" and not v["is_duplicate"]) for v in values)
        return dict(counts=counts, checks=checks, hashes=hashes, ids=sorted(r[0] for r in rows),
                    duplicates=sum(v["is_duplicate"] for v in values))

    def close(self):
        self.repo.close()
        self.store.client.close()


if __name__ == "__main__":
    build()
