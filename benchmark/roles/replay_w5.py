"""P6 isolated W5 equivalence gate with shared 48h past-only matching semantics."""
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4
import json
import sys
from time import perf_counter

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "src"), str(Path(__file__).parent)]

import duckdb
import polars as pl
from a2.config import atomic_json
from a2.processing import prepare
from a2.projection import stream_projection
from auxiliary import activate_frozen
from config import MatchConfig
from experiment import current, core_fingerprint, digest, freeze_harness
from replay_generations import Delivery, Generations
from streaming.message import normalize_article
from streaming.pipeline import clean_article


def fixture():
    first = dict(source="tuoitre", title="Xe tải va chạm xe máy tại Cầu Giấy, Hà Nội, 2 người tử vong",
                 description="Tai nạn xảy ra trên đường Xuân Thủy, quận Cầu Giấy, Hà Nội.", content="",
                 link="https://tuoitre.vn/role-update-fixture.htm", pub_date="2026-11-17T08:00:00+07:00",
                 crawled_at="2026-12-01T08:00:00+00:00")
    revised = dict(first, title=first["title"].replace("2 người", "3 người"), crawled_at="2026-12-01T09:00:00+00:00")
    late = dict(first, source="vnexpress", link="https://vnexpress.net/role-late-fixture.html",
                title="Hà Nội: 2 người chết khi xe máy bị ôtô tải đâm",
                description="Lực lượng cứu hộ xác nhận vụ tông xe trên đường Xuân Thủy, quận Cầu Giấy, Hà Nội. Hai phương tiện va chạm vào sáng 17/11/2026.",
                pub_date="2026-11-17T07:30:00+07:00")
    retract = dict(first, title="Dự báo thời tiết Hà Nội", description="Trời có mây, nhiệt độ giảm.",
                   crawled_at="2026-12-01T10:00:00+00:00")
    records = [Delivery(i, json.dumps(dict(article=article, bronze_reference="synthetic-W5/p6",
               schema_version=1), ensure_ascii=False).encode()) for i, article in
               enumerate((first, revised, late, retract, first))]
    keys = [clean_article(normalize_article(row))["article_key"] for row in (first, late)]
    return records, keys


def project(frame, directory, version, annotations=None):
    catalog, paths = prepare(frame, directory/"silver", annotations=annotations or {}, enrich=False)
    return project_prepared(catalog, paths, directory, version)


def project_prepared(catalog, paths, directory, version):
    if version == "fault-injected":
        # Deliberate obsolete extraction on private Silver, carried into Gold.
        for path in paths.values():
            rows = pl.read_parquet(path)
            if rows.height:
                rows.with_columns(pl.lit(999).cast(rows.schema["fatalities"]).alias("fatalities")).write_parquet(path)
    gold = directory/"gold.duckdb"
    stream_projection(paths, catalog, gold, config=MatchConfig(radius_hours=48))
    queries = {
        "articles": "SELECT article_key, title, fatalities, injuries FROM provisional_articles ORDER BY 1",
        "events": """SELECT anchor_article_key, province, district, total_fatalities, total_injuries,
                         article_count FROM provisional_events ORDER BY 1""",
        "links": """SELECT a.article_key, e.anchor_article_key, a.decision FROM provisional_event_articles a
                    JOIN provisional_events e USING(event_id) ORDER BY 1""",
        "reviews": "SELECT article_key, reasons FROM provisional_match_reviews ORDER BY 1",
    }
    with duckdb.connect(str(gold), read_only=True) as db:
        answer = {k: [list(row) for row in db.execute(sql).fetchall()] for k, sql in queries.items()}
    assert sorted(r[0] for r in answer["articles"]) == sorted(
        r[0] for r in answer["links"] + answer["reviews"])
    return answer


def exercise(root, strategy, records, keys, reader):
    run = Generations(root, records, strategy)
    results = {}
    master = None
    for step, end, version in (("initial", 1, "v1"), ("corrected", 2, "v1"), ("late", 3, "v1"),
                               ("retracted", 4, "v1"), ("stale", 5, "v1"),
                               ("fault", 5, "fault-injected"), ("repaired", 5, "v2")):
        started = perf_counter()
        if strategy == "lambda" and step in ("initial", "late", "stale", "repaired"):
            cutoff = {"initial": 1, "late": 2, "stale": 3, "repaired": 5}[step]
            master = run.prefix(cutoff, project, version)
            if cutoff < end:
                assert master["answer"] == results["corrected" if cutoff == 2 else "late"]["answer"]
        staged = run.stage(end, version, project, master)
        previous = run.current()
        if step == "retracted":
            # Recover with an unpublished generation still on disk.
            run = Generations(root, records, strategy)
            assert run.current() == previous
            abandoned = staged
            staged = run.stage(end, version, project, master)
            assert staged["answer"] == abandoned["answer"]
        publishing = perf_counter()
        active = run.publish(staged)
        receipt = reader.wait(active["id"])
        if receipt["read_s"] < publishing or (receipt["end"], receipt["version"]) != (end, version):
            raise ValueError("Invalid dashboard receipt")
        active["visibility"] = dict(receipt, stage_to_read_s=receipt["read_s"]-started,
                                    publish_start_to_read_s=receipt["read_s"]-publishing)
        if step == "retracted":
            try:
                run.publish(abandoned)
            except ValueError as error:
                assert str(error) == "Outdated publication"
            else:
                raise AssertionError("Outdated publication accepted")
        answer = active["answer"]
        expected = keys[:1] if end < 3 else keys if end == 3 else keys[1:]
        assert sorted(r[0] for r in answer["articles"]) == sorted(expected)
        assert active["revision"] == min(4, end)
        if step == "corrected":
            assert answer["articles"][0][2] == 3
        if step == "fault":
            assert answer["articles"][0][2] == 999
        if step in ("stale", "repaired"):
            assert answer == results["retracted"]["answer"] and answer["articles"][0][2] != 999
        if master and master["end"] == end:
            assert master["answer"] == answer
        results[step] = active
    return results


def run(exp):
    from replay_reader import DashboardReader
    source = core_fingerprint()
    assert source == json.loads((exp/"checkpoints.json").read_bytes())["core_sha256"]
    pointer = ROOT/"data_artifacts/dashboard_current.json"
    before = digest(pointer)
    activate_frozen(exp)
    trial = "P6-W5-" + uuid4().hex[:12]
    target = exp/"replay_checks"/trial
    target.mkdir(parents=True, exist_ok=False)
    records, keys = fixture()
    report = dict(trial_id=trial, core_sha256=source, status="running", ranking_eligible=False,
                  harness_sha256=freeze_harness(target), strategies={}, radius_hours=48,
                  scope="W5 checkpoint and Gold equivalence with a concurrent dashboard data reader. No browser rendering.")
    try:
        with TemporaryDirectory(dir="/work") as tmp:
            for strategy in ("batch", "lambda", "kappa"):
                root = Path(tmp)/strategy
                with DashboardReader(Generations(root, records, strategy)) as reader:
                    result = exercise(root, strategy, records, keys, reader)
                if len(reader.receipts) != 7:
                    raise ValueError("Expected all seven W5 generations")
                for record in result.values():
                    record["visibility"].update(reader.receipts[record["id"]])
                report["strategies"][strategy] = result
                assert all(record["answer"] == report["strategies"]["batch"][step]["answer"]
                           for step, record in result.items())
        report.update(status="passed", equivalent=True, dashboard_generations=21,
                      dataset_sha256=result["repaired"]["log_sha256"])
    except BaseException as error:
        report.update(status="failed", error=repr(error))
        raise
    finally:
        report.update(business_source_unchanged=core_fingerprint()==source,
                      production_pointer_unchanged=digest(pointer)==before)
        if not report["business_source_unchanged"] or not report["production_pointer_unchanged"]:
            report["status"] = "invalid"
        atomic_json(target/"replay_validation.json", report)
    assert report["status"] == "passed"


if __name__ == "__main__":
    run(current(sys.argv[1]).resolve())
