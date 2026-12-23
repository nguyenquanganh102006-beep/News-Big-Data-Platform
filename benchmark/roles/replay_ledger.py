"""P6 input gate for both traffic profiles. No ranking or dashboard latency claims."""
from contextlib import closing
from hashlib import sha256
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from time import perf_counter
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "src"), str(Path(__file__).parent)]
from a2.bulk_state import BulkState
from a2.config import atomic_json
from experiment import current, core_fingerprint, digest, freeze_harness
from replay_inputs import audit, iter_input, HISTORY, TRAFFIC


def ledger_hash(db):
    result = sha256()
    cursor = db.execute("SELECT article_key,fingerprint,payload FROM raw_articles ORDER BY article_key")
    while rows := cursor.fetchmany(2048):
        for key, fingerprint, payload in rows:
            result.update(json.dumps([key, fingerprint, json.loads(payload)], sort_keys=True,
                                     ensure_ascii=False, separators=(",", ":")).encode())
            result.update(b"\n")
    return result.hexdigest()


def verify(state, expected_bad, expected_keys, messages, new_keys, live_start):
    counts = state.counts()
    if counts != dict(articles=len(expected_keys), messages=messages, quarantined=len(expected_bad)):
        raise ValueError("Unexpected journal accounting")
    db = state.db
    bad = dict(db.execute("SELECT offset_id,error FROM kafka_messages WHERE status='quarantined'").fetchall())
    if bad != expected_bad:
        raise ValueError("Quarantine mismatch")
    keys = [row[0] for row in db.execute("SELECT article_key FROM raw_articles ORDER BY article_key").fetchall()]
    if keys != sorted(expected_keys) or state.meta("revision") != len(keys):
        raise ValueError("Changed article identity or revision")
    live = dict(db.execute("""SELECT status,count(*) FROM kafka_messages WHERE offset_id>=?
                           GROUP BY status""", [live_start]).fetchall())
    if live != ({"inserted": new_keys} if new_keys else {"unchanged": messages-live_start}):
        raise ValueError("Live fixture is not wholly novel or wholly overlapping")
    return dict(counts=counts, statuses=live, revision=state.meta("revision"), facts_sha256=ledger_hash(db))


def run_profile(exp, directory, profile, report, validation, *, traffic=None):
    expected_bad = ({item["row"]: item["error"] for item in validation["invalid_records"]}
                    if profile == "overlap" else {int(k): v for k,v in report["invalid_after_holdout"].items()})
    expected = report["profiles"][profile]
    live_start = expected["messages"]-report["live_rows"]
    path = directory/"journal.duckdb"
    block_hash = sha256()
    start = perf_counter()
    with closing(BulkState(path)) as state:
        state.db.execute("SET memory_limit='512MB'")
        first_live = True
        source = traffic.ordered_blocks() if traffic else iter_input(exp, report, profile)
        acknowledgements = []
        for dataset, records in source:
            if dataset == TRAFFIC and first_live:
                first_live = False
                assert state.counts()["messages"] == records[0].offset == live_start
                assert state.counts()["articles"] == report["valid_final_keys"]-expected["new_keys"]
            stats = state.ingest(records)
            if traffic and dataset == TRAFFIC:
                acknowledgements.append((records[-1].offset+1, perf_counter()))
            if stats["replayed"] or stats["updated"]:
                raise ValueError("Unexpected journal replay or update")
            for record in records:
                block_hash.update(sha256(record.value).digest())
        elapsed = perf_counter()-start
    with closing(BulkState(path)) as state:
        state.db.execute("SET memory_limit='512MB'")
        result = verify(state, expected_bad, validation["valid_keys"], expected["messages"],
                        expected["new_keys"], live_start)
        stored = sha256()
        cursor = state.db.execute("SELECT offset_id,message_fingerprint FROM kafka_messages ORDER BY offset_id")
        offset = 0
        while rows := cursor.fetchmany(2048):
            for number, fingerprint in rows:
                if number != offset:
                    raise ValueError("Missing offset")
                offset += 1
                stored.update(bytes.fromhex(fingerprint))
        assert stored.digest() == block_hash.digest()
        if state.ingest(records)["replayed"] != len(records) or ledger_hash(state.db) != result["facts_sha256"]:
            raise ValueError("Replaying the last live offsets changed article facts")
        result.update(wire_sha256=stored.hexdigest(), repeated_offsets=len(records),
                      ingest_s=elapsed, journal_bytes=path.stat().st_size)
        if traffic:
            from broker_timing import quantiles
            sent = traffic.arrivals()
            committed = []
            for end, at in acknowledgements:
                committed.extend([at]*(end-live_start-len(committed)))
            if len(committed) != len(sent) or any(t < s for t,s in zip(committed, sent)):
                raise ValueError("Invalid journal arrival accounting")
            result["traffic"] = dict(
                rate=traffic.rate, sent_s=sent, start_s=traffic.start,
                history_consumed_s=traffic.history_finished,
                sends_during_history=sum(s <= traffic.history_finished for s in sent),
                journal_receipts=acknowledgements,
                send_to_journal_s=quantiles(t-s for t,s in zip(committed, sent)),
                schedule_lag_s=quantiles(max(0, s-traffic.start-i/traffic.rate) for i,s in enumerate(sent)))
    return result


def run(exp, paced=False):
    core = core_fingerprint()
    assert core == json.loads((exp/"checkpoints.json").read_bytes())["core_sha256"]
    pointer = ROOT/"data_artifacts/dashboard_current.json"
    before = digest(pointer)
    name = "P6-ledger-"+uuid4().hex[:12]
    target = exp/"replay_checks"/name
    target.mkdir(parents=True)
    result = dict(status="running", trial_id=name, core_sha256=core, profiles={},
                  harness_sha256=freeze_harness(target), ranking_eligible=False,
                  paced=paced, scope=("Concurrent W1 arrivals during W3 ingestion. Journal timing only."
                                      if paced else "Sequential input validation only. No concurrent traffic or Gold generation."))
    try:
        report = audit(exp)
        atomic_json(target/"input_audit.json", report)
        validation_path = exp/"datasets"/HISTORY/"input_validation.json"
        validation = json.loads(validation_path.read_bytes())
        assert digest(validation_path) == report["validation_sha256"]
        result["audit_sha256"] = digest(target/"input_audit.json")
        for profile in ("overlap", "holdout"):
            with TemporaryDirectory(dir="/work") as directory:
                args = exp, Path(directory), profile, report, validation
                if paced:
                    from replay_traffic import Traffic
                    with Traffic(exp, report, profile).running() as traffic:
                        result["profiles"][profile] = run_profile(*args, traffic=traffic)
                else:
                    result["profiles"][profile] = run_profile(*args)
        assert result["profiles"]["overlap"]["facts_sha256"] == result["profiles"]["holdout"]["facts_sha256"]
        result.update(status="passed", facts_equal=True)
    except BaseException as error:
        result.update(status="failed", error=repr(error))
        raise
    finally:
        result.update(business_source_unchanged=core_fingerprint()==core,
                      production_pointer_unchanged=digest(pointer)==before)
        if not result["business_source_unchanged"] or not result["production_pointer_unchanged"]:
            result["status"] = "invalid"
        atomic_json(target/"ledger_validation.json", result)
    assert result["status"] == "passed"


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("experiment")
    parser.add_argument("--paced", action="store_true")
    args = parser.parse_args()
    run(current(args.experiment).resolve(), args.paced)
