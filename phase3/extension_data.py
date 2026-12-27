"""Read the frozen Extreme observations and lock additional real Phase 3 inputs.

Run in the Phase 3 processor container after the original experiment is idle.
Only aggregate data and hashes leave /work. Never modify the Phase 2 volume.
"""
from bisect import bisect_left
from collections import Counter, defaultdict
import csv
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
from pathlib import Path

import duckdb

from phase3.audit import distribution
from phase3.dataset import HASHES, ROOT, encode

EXTREME = Path("/base/extreme")
WORK = Path("/work")
REPORTS = Path(__file__).resolve().parent / "reports"
CORPUS_SHA = "acf403ec53b805457819a17b939424ee894ee0decfe0495a67fb8b6dab87cebf"
HOUR = timedelta(hours=1)
LOAD_SIZES = (120, 600, 1200)
HISTORY_SIZES = (50, 400, 800, 5000, 20000)


def locked_write(path, payload):
    if path.exists():
        if sha256(path.read_bytes()).digest() != sha256(payload).digest():
            raise FileExistsError(f"Refusing to overwrite different data in {path}")
        return
    tmp = path.with_suffix(path.suffix+".partial")
    tmp.write_bytes(payload)
    tmp.replace(path)


def save_table(name, values):
    import io
    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=list(values[0]), lineterminator="\n")
    writer.writeheader()
    writer.writerows(values)
    payload = buffer.getvalue().encode()
    locked_write(REPORTS/name, payload)
    return dict(filename=name, rows=len(values), sha256=sha256(payload).hexdigest())


def stamp(value):
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds")


def key(row):
    return row["article_key"]


def order(row):
    return row["published_at"], key(row)


def bounds(rows):
    return dict(start=rows[0]["published_at"], last=rows[-1]["published_at"])


def fraction(count, total):
    return count/total if total else None


def snapshot():
    """Audit actual provisional decisions; no assignment is used as an input feature."""
    with duckdb.connect() as db:
        db.execute("SET threads=2; SET TimeZone='UTC'")
        stream = db.execute(f"""SELECT article_key,published_at,accident_label,duplicate_status
            FROM read_parquet('{EXTREME}/silver/stream/*.parquet',union_by_name=true)
            ORDER BY published_at,article_key""").fetchall()
        duplicate_pairs = db.execute(f"""SELECT article_key,duplicate_of_article_key
            FROM read_parquet('{EXTREME}/silver/batch/*.parquet',union_by_name=true)
            WHERE is_duplicate ORDER BY published_at,article_key""").fetchall()
    labels = {k: label for k, _, label, _ in stream}
    if len(labels) != len(stream):
        raise ValueError("expected one current Streaming row per article key")
    with duckdb.connect(str(EXTREME/"state.duckdb"), read_only=True) as db:
        statuses = dict(db.execute("SELECT status,count(*) FROM kafka_messages GROUP BY 1").fetchall())
    with duckdb.connect(str(EXTREME/"stream.duckdb"), read_only=True) as db:
        db.execute("SET TimeZone='UTC'")
        anchors = db.execute("""SELECT anchor_article_key,anchor_published_at
                                FROM provisional_events ORDER BY 2,1""").fetchall()
        evidence = db.execute("""SELECT article_key,score_details FROM provisional_event_articles
            UNION ALL SELECT article_key,decision_details FROM provisional_match_reviews
            WHERE status='pending' ORDER BY 1""").fetchall()
        matches = db.execute("""SELECT l.article_key,e.anchor_article_key
            FROM provisional_event_articles l JOIN provisional_events e USING(event_id)
            WHERE l.decision='matched' ORDER BY 1,2""").fetchall()
    candidates, semantic = {}, set()
    for k, raw in evidence:
        details = json.loads(raw)
        scores = details["scores"]
        candidates[k] = len(scores)
        if any(s.get("semantic_score") is not None for s in scores):
            semantic.add(k)
    if len(candidates) != len(evidence) or set(candidates) != {k for k in labels if labels[k]=="accident"}:
        raise ValueError("unexpected provisional coverage")
    labels_count = Counter(labels.values())
    summary = dict(ingestion=statuses, accepted_observations=sum(statuses.values())-statuses.get("quarantined",0),
                   stream_keys=len(labels), labels=labels_count,
                   provisional_duplicate_status=Counter(status for *_,status in stream),
                   historical_batch_confirmed_duplicates=len(duplicate_pairs),
                   provisional_l2_articles=len(candidates), provisional_events=len(anchors),
                   matched=len(matches), scored_candidates=distribution(candidates.values()),
                   nonempty_candidate_sets=sum(n>0 for n in candidates.values()),
                   semantic_evidence_articles=len(semantic),
                   semantic_evidence_share_all=fraction(len(semantic),len(labels)),
                   semantic_evidence_share_l2=fraction(len(semantic),len(candidates)),
                   dense_calls=None, stream_l2_share=fraction(len(candidates),len(labels)))
    return labels, sorted(t for _,t in anchors), candidates, matches, duplicate_pairs, summary


def origin(name):
    file = name.rsplit("/",1)[-1]
    if file.startswith("backfill"):
        return "backfill"
    if file.startswith("articles_") or file.startswith("history_"):
        return "archive"
    if name.startswith("english/") and not name.startswith("english/rss/"):
        return "supplement"
    return "rss"


def observations(labels):
    raw_hours = Counter()
    channels = defaultdict(Counter)
    files = defaultdict(lambda: [0, set(), None, None])
    first_published = {}
    first_capture = {}
    urls = set()
    for part, expected in HASHES.items():
        h = sha256()
        with (ROOT/(part+".jsonl")).open("rb") as f:
            for line in f:
                h.update(line)
                row = json.loads(line)
                k = key(row)
                if k not in labels:
                    raise ValueError("article outside frozen journal")
                first_published.setdefault(k, row)
                captured = datetime.fromisoformat(row["captured_at"])
                first_capture[k] = min(first_capture.get(k,captured), captured)
                hour = captured.replace(minute=0, second=0, microsecond=0)
                raw_hours[hour] += 1
                urls.add(row["url_id"])
                filename = row["id"].rsplit(":",1)[0]
                channels[hour][origin(filename)] += 1
                bucket = files[filename]
                bucket[0] += 1
                bucket[1].add(k)
                bucket[2] = min(bucket[2] or captured, captured)
                bucket[3] = max(bucket[3] or captured, captured)
        if h.hexdigest() != expected:
            raise ValueError("input checksum mismatch " + part)
    if first_published.keys() != labels.keys():
        raise ValueError("mismatch between Bronze and Silver keys")
    crawl = [dict(source_file_sha256=sha256(name.encode()).hexdigest(), source_type=origin(name), first_capture_utc=stamp(a),
                  last_capture_utc=stamp(b), observations=n, keys=len(keys))
             for name,(n,keys,a,b) in sorted(files.items(), key=lambda pair:(pair[1][2],pair[0]))]
    info = dict(raw_observations=sum(raw_hours.values()), unique_urls=len(urls),
                unique_keys=len(first_published), crawl_files=save_table("extension_files.csv",crawl),
                observations_per_file=distribution(r["observations"] for r in crawl))
    return sorted(first_published.values(),key=order), first_capture, raw_hours, channels, info


def interval_count(values, lo, hi):
    return bisect_left(values,hi)-bisect_left(values,lo)


def hourly(rows, captures, raw, channels, labels, anchors):
    unique = sorted(captures.values())
    accidents = sorted(t for k,t in captures.items() if labels[k]=="accident")
    pub = sorted(datetime.fromisoformat(r["published_at"]) for r in rows)
    pub_accidents = sorted(datetime.fromisoformat(r["published_at"]) for r in rows if labels[key(r)]=="accident")
    clock = min(min(raw), pub[0].replace(minute=0,second=0,microsecond=0))
    values = []
    while clock <= max(max(raw),pub[-1]):
        end = clock + HOUR
        values.append(dict(hour_utc=stamp(clock), capture_observations=raw[clock],
                           rss=channels[clock]["rss"], archive=channels[clock]["archive"],
                           backfill=channels[clock]["backfill"], supplement=channels[clock]["supplement"],
                           first_seen_keys=interval_count(unique,clock,end),
                           capture_observations_24h=sum(raw[clock-i*HOUR] for i in range(24)),
                           first_seen_keys_24h=interval_count(unique,end-24*HOUR,end),
                           first_seen_accidents_4h=interval_count(accidents,end-4*HOUR,end),
                           first_publication_keys_24h=interval_count(pub,end-24*HOUR,end),
                           first_publication_accidents_4h=interval_count(pub_accidents,end-4*HOUR,end),
                           provisional_event_anchors_4h=interval_count(anchors,end-4*HOUR,end)))
        clock = end
    capture_period = [r for r in values if stamp(min(raw)) <= r["hour_utc"] <= stamp(max(raw))]
    nonempty = [r for r in capture_period if r["capture_observations"]]
    def describe(group):
        return {field:distribution(v[field] for v in group) for field in group[0] if field!="hour_utc"}
    pub_period = [r for r in values if stamp(pub[0].replace(minute=0,second=0,microsecond=0))
                  <= r["hour_utc"] <= stamp(pub[-1])]
    return dict(table=save_table("extension_hours.csv", values),
                hours_including_gaps=describe(capture_period), capture_active_hours=describe(nonempty),
                publication_period=describe(pub_period),
                observed_hours_at_least={str(n):sum(r["first_seen_keys"]>=n for r in nonempty)
                                         for n in (3600,18000,36000)})


def cohorts(rows, original):
    history, stream = original["history"],original["stream"]
    end = history[-1]["published_at"]
    reserved = {key(r) for name in ("history","stream","pilot") for r in original[name]}
    extras = [r for r in rows if r["published_at"] <= end and key(r) not in reserved]
    if len(extras)<19200:
        raise ValueError("not enough eligible mixed historical articles")
    # Preserve each suffix exactly. The state builder orders its selected suffix
    # by publication before fitting L1 and updating Gold.
    pool = extras[-19200:] + history
    blocked = {key(r) for r in pool+original["pilot"]}
    load = [r for r in rows if r["published_at"]>=stream[0]["published_at"] and key(r) not in blocked][:LOAD_SIZES[-1]]
    if len(load)!=LOAD_SIZES[-1]:
        raise ValueError("insufficient real records after the B4 state")
    return dict(history=pool,stream=stream,pilot=original["pilot"],controls=original["controls"],load=load)


def diagnostic(rows, pilot, scores, matches, duplicates):
    """Separate challenge set. Select on prior A2 evidence, never on engine speed."""
    exclude = {key(r) for r in pilot}
    options = [r for r in rows if key(r) not in exclude]
    lookup = {key(r):i for i,r in enumerate(options)}
    links = [(lookup[a],lookup[b]) for a,b in matches if a in lookup and b in lookup]
    pairs = [(lookup[a],lookup[b]) for a,b in duplicates if a in lookup and b in lookup]
    # Prefer a start immediately before two members of one provisional event.
    suitable = [min(a,b) for a,b in links if min(a,b)>=5000 and min(a,b)<len(options)-400]
    start = min(suitable, default=5000)
    history = options[start-5000:start]
    required = {j for a,b in links if min(a,b)>=start for j in (a,b)}
    possible_pairs = [(a,b) for a,b in pairs if min(a,b)>=start]
    for a,b in possible_pairs[:12]:
        required.update((a,b))
    for i in [i for i in range(start,len(options)) if scores.get(key(options[i]),0)>0][:32]:
        required.add(i)
    if len(required)>400:
        raise ValueError("challenge set exceeds locked diagnostic size")
    for i in range(start,len(options)):
        if len(required)==400:
            break
        required.add(i)
    chosen = [options[i] for i in sorted(required)]
    selected = {key(r) for r in chosen}
    return history,chosen,dict(
        matched_pairs_in_phase2=sum(a in selected and b in selected for a,b in matches),
        historical_duplicate_pairs_in_phase2=sum(a in selected and b in selected for a,b in duplicates),
        scored_in_phase2=sum(scores.get(k,0)>0 for k in selected))


def summary(group, labels):
    if len({key(r) for r in group})!=len(group):
        raise ValueError("repeated key within a cohort")
    return dict(rows=len(group), urls=len({r["url_id"] for r in group}),
                sources=len({r["article"]["source"] for r in group}),
                languages=Counter(r["language"] for r in group),
                phase2_stream_labels=Counter(labels[key(r)] for r in group),
                publication=bounds(sorted(group,key=order)),
                sha256=sha256(encode(group)).hexdigest(),
                key_order_sha256=sha256(encode([key(r) for r in group])).hexdigest())


def main():
    source = (WORK/"corpus.json").read_bytes()
    if sha256(source).hexdigest()!=CORPUS_SHA:
        raise ValueError("original Phase 3 corpus changed")
    original = json.loads(source)
    labels,anchors,scores,matches,duplicates,previous = snapshot()
    rows,first_capture,raw,channels,info = observations(labels)
    if previous["accepted_observations"]!=info["raw_observations"]:
        raise ValueError("journal counts do not agree with inputs")
    info.update(hourly=hourly(rows,first_capture,raw,channels,labels,anchors),prior_decisions=previous)
    data = cohorts(rows,original)
    data["diagnostic_history"],data["diagnostic"],selection = diagnostic(
        rows, data["pilot"], scores, matches, duplicates)
    for history,stream in (("history","stream"),("history","load"),("diagnostic_history","diagnostic")):
        if set(map(key,data[history])) & set(map(key,data[stream])):
            raise ValueError("history overlaps stream")
        if max(map(order,data[history])) >= min(map(order,data[stream])):
            raise ValueError("future history")
    payload = encode(data)
    info.update(schema="phase3-extension-v1", original_sha256=CORPUS_SHA, locked_inputs=HASHES,
                extended_sha256=sha256(payload).hexdigest(), size_bytes=len(payload),
                cohorts={k:summary(v,labels) for k,v in data.items()},
                diagnostic_evidence=selection,
                b7={str(n):summary(data["load"][:n],labels) for n in LOAD_SIZES}, b4={})
    reference = datetime.fromisoformat(data["stream"][0]["published_at"])
    for n in HISTORY_SIZES:
        group = data["history"][-n:]
        recent = [(reference-datetime.fromisoformat(r["published_at"]),key(r)) for r in group]
        info["b4"][str(n)] = dict(summary(group,labels),
            prior_24h=sum(dt<=24*HOUR for dt,_ in recent),
            prior_4h=sum(dt<=4*HOUR for dt,_ in recent),
            prior_4h_phase2_accident_labels=sum(dt<=4*HOUR and labels[k]=="accident" for dt,k in recent))
    locked_write(WORK/"extended.json", payload)
    locked_write(REPORTS/"extension_dataset.json", (json.dumps(info,sort_keys=True,indent=2)+"\n").encode())
    print(json.dumps({k:info[k] for k in ("extended_sha256","size_bytes","diagnostic_evidence")},indent=2))


if __name__=="__main__":
    main()
