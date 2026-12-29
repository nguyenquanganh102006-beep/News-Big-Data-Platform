"""Validate and report the second, deeper identity review against frozen inputs."""

import csv
from datetime import timedelta
import hashlib
import json
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
import polars as pl
import duckdb
from news_platform.common.local_orc import read_frame
from news_platform.preprocessing.content_dedup import _plain, _utc
from news_platform.preprocessing.duplicate_evidence import (
    content_key,
    title_guard,
    description_tokens,
    description_adds_information,
)

OUT = ROOT / "data_artifacts/identity_deep_review_20261129"


def dump(name, value):
    (OUT / name).write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding="utf-8")


def report():
    before = pl.read_parquet(OUT / "before_results/rss_corpus/optimized.parquet")
    after = pl.read_parquet(OUT / "rss_final/optimized.parquet")
    original_cols = ["article_key", "source", "language", "title", "description", "pub_date"]
    assert before.select(original_cols).equals(after.select(original_cols))
    rows = {r["article_key"]: r for r in after.to_dicts()}
    ledger = []
    near_index = 0
    near_seen = 0
    exact_seen = 0
    # All 44 nonidentical pairs were inspected as displayed title/lead pairs.
    # The 285 exact pairs were checked by normalized equality and reviewed in
    # 204 grouped title/lead signatures; this does not certify unseen bodies.
    separate_format = {3, 4, 5, 22}
    different_subject = {17, 18, 21, 31, 32, 39}
    changed_or_extended = {6, 8, 9, 19, 20, 23, 24, 25, 26, 28, 29, 30, 42, 44}
    for previous in before.filter(pl.col("is_duplicate")).to_dicts():
        current = rows[previous["article_key"]]
        original = rows[previous["duplicate_of_article_key"]]
        exact = all(
            _plain(current.get(f)) == _plain(original.get(f)) for f in ("title", "description")
        )
        if exact:
            exact_seen += 1
            manual = "identical_normalized_saved_rss"
        else:
            near_index += 1
            near_seen += 1
            manual = (
                "different_article_format"
                if near_index in separate_format
                else "different_or_insufficiently_identified_subject"
                if near_index in different_subject
                else "changed_or_extended_saved_lead"
                if near_index in changed_or_extended
                else "copy_compatible_saved_metadata_not_full_body_proof"
            )
        a, b = title_guard(current["title"]), title_guard(original["title"])
        reasons = []
        if a[:2] != b[:2]:
            reasons.append("protected_subject_or_format_changed")
        if a[2] and b[2] and a[2] != b[2]:
            reasons.append("quoted_subject_changed")
        if min(len(re.findall(r"\w+", _plain(r["description"]))) for r in (current, original)) < 6:
            reasons.append("insufficient_saved_text")
        if description_adds_information(
            description_tokens(_plain(current["description"])),
            description_tokens(_plain(original["description"])),
        ):
            reasons.append("new_information_in_lead")
        if content_key(_plain(current["description"])) != content_key(
            _plain(original["description"])
        ):
            reasons.append("normalized_lead_not_identical")
        ledger.append(
            {
                "article_key": current["article_key"],
                "title": current["title"],
                "previous_canonical_key": original["article_key"],
                "canonical_title": original["title"],
                "previous_similarity": previous["duplicate_similarity"],
                "current_status": current["duplicate_status"],
                "is_duplicate_now": current["is_duplicate"],
                "current_canonical": current["duplicate_of_article_key"],
                "candidate_of": current["duplicate_candidate_of_article_key"],
                "manual_saved_metadata_assessment": manual,
                "diagnostic_reasons": reasons,
                "review_basis": "Saved RSS metadata only. All nonidentical pairs inspected; exact metadata pairs verified by normalization and grouped display. No unseen body checked.",
            }
        )
    assert len(ledger) == 329 and exact_seen == 285 and near_seen == 44
    for row in after.filter(pl.col("is_duplicate")).to_dicts():
        anchor = rows[row["duplicate_of_article_key"]]
        assert not anchor["is_duplicate"]
        assert anchor["language"] == row["language"]
        delta = _utc(row["pub_date"]) - _utc(anchor["pub_date"])
        assert timedelta(0) <= delta <= timedelta(hours=24)
        assert content_key(_plain(row["description"])) == content_key(_plain(anchor["description"]))
    assert (
        after.filter((pl.col("duplicate_status") == "candidate") & pl.col("is_duplicate")).height
        == 0
    )
    dump("previous_329_duplicate_pair_review.json", ledger)
    with (OUT / "previous_329_duplicate_pair_review.csv").open(
        "w", encoding="utf-8-sig", newline=""
    ) as h:
        writer = csv.DictWriter(h, fieldnames=ledger[0].keys())
        writer.writeheader()
        writer.writerows(
            {
                k: json.dumps(v, ensure_ascii=False) if isinstance(v, list) else v
                for k, v in row.items()
            }
            for row in ledger
        )
    new = json.loads((OUT / "events_release/summary.json").read_text(encoding="utf-8"))
    old = json.loads(
        (ROOT / "data_artifacts/bilingual_identity_20261129/verified/summary.json").read_text(
            encoding="utf-8"
        )
    )
    current = json.loads((OUT / "events_release/batch_decisions.json").read_text(encoding="utf-8"))
    previous = json.loads(
        (OUT / "before_results/verified/batch_decisions.json").read_text(encoding="utf-8")
    )
    extracted = {
        r["article_key"]: r
        for lang in ("en", "vi")
        for r in read_frame(
            ROOT / f"data/silver/extraction_full_review_20261129_release/{lang}/extracted.orc"
        ).to_dicts()
    }
    # Read-only export keeps review scores available even if an earlier audit
    # runner was loaded before score-details export was added.
    with duckdb.connect(str(OUT / "events_release/batch.duckdb"), read_only=True) as db:
        for key, detail in db.execute(
            "SELECT article_key,decision_details FROM canonical_match_reviews WHERE status='pending'"
        ).fetchall():
            current[key]["details"] = json.loads(detail)
    dump("complete_batch_decisions.json", current)
    changes = []
    groups = []
    seen = set()
    for key, decision in current.items():
        if key in previous and (
            previous[key]["decision"] != decision["decision"]
            or previous[key].get("members") != decision.get("members")
        ):
            changes.append(
                {
                    "article_key": key,
                    "title": extracted[key]["title"],
                    "language": extracted[key]["language"],
                    "before": previous[key],
                    "after": decision,
                }
            )
        members = decision.get("members", [])
        if len(members) > 1 and tuple(members) not in seen:
            seen.add(tuple(members))
            groups.append(
                [
                    {
                        "article_key": k,
                        "title": extracted[k]["title"],
                        "description": extracted[k].get("description"),
                        "incident_date": extracted[k].get("incident_date"),
                        "road": extracted[k].get("road"),
                        "province": extracted[k].get("province"),
                    }
                    for k in members
                ]
            )
    dump("event_decision_changes.json", changes)
    dump("multi_article_event_groups.json", groups)
    pair_checks = json.loads(
        (
            ROOT / "data_artifacts/bilingual_identity_20261129/manual_event_pair_checks.json"
        ).read_text(encoding="utf-8")
    )
    for pair in pair_checks:
        a, b = current.get(pair["left"], {}), current.get(pair["right"], {})
        pair["after_same_group"] = bool(a.get("members")) and a.get("members") == b.get("members")
        pair["after_left_decision"] = a.get("decision")
        pair["after_right_decision"] = b.get("decision")
    dump("development_event_pair_checks.json", pair_checks)
    b = (OUT / "tests_release.log").read_bytes()
    log = b.decode("utf-16" if b.startswith(b"\xff\xfe") else "utf-8", errors="replace")
    match = re.search(r"Ran (\d+) tests", log)
    assert match and "OK (skipped=5)" in log
    summary = {
        "rss_input": after.height,
        "previous_duplicate_pairs_reviewed": len(ledger),
        "exact_metadata_pairs_checked": exact_seen,
        "nonidentical_pairs_inspected": near_seen,
        "duplicates_before": before["is_duplicate"].sum(),
        "duplicates_after": after["is_duplicate"].sum(),
        "candidates_retained": after.filter(pl.col("duplicate_status") == "candidate").height,
        "previously_suppressed_now_retained": sum(not x["is_duplicate_now"] for x in ledger),
        "duplicate_invariants_passed": True,
        "events_input": new["input"],
        "events_after_dedup": new["retained"],
        "batch_before": {k: old["batch"][k] for k in ("new_event", "matched", "needs_review")},
        "batch_after": {k: new["batch"][k] for k in ("new_event", "matched", "needs_review")},
        "stream_24h": new["stream"],
        "batch_48h_stream_24h_equal": new["batch_stream_same_decisions_and_groups"],
        "same_48h_config_equal": new["shared_config_equal"],
        "multi_article_groups": len(groups),
        "changed_decisions_or_groups": len(changes),
        "development_same_pairs_still_unlinked": sum(
            p["expected"] == "same_event" and not p["after_same_group"] for p in pair_checks
        ),
        "tests_run": int(match.group(1)),
        "tests_passed": int(match.group(1)) - 5,
        "tests_skipped": 5,
        "article_body_requests": 0,
        "live_gold_published": False,
        "dashboard_published": False,
        "limitations": [
            "Duplicate evidence is saved RSS text, not equality of unseen full bodies.",
            "Development event pairs and inspected output groups are not an independent accuracy dataset.",
            "Two sparse Vietnamese reference pairs have no saved bodies; do not force their event identities.",
            "English event audit reads explicitly supplied Silver snapshots; it does not enable English feeds in the live A2 source registry.",
        ],
    }
    code = [
        "src/news_platform/preprocessing/content_dedup.py",
        "src/news_platform/preprocessing/duplicate_evidence.py",
        "src/news_platform/matching/profile.py",
        "src/news_platform/matching/location.py",
        "src/news_platform/matching/identity_evidence.py",
        "src/news_platform/matching/adapter.py",
        "src/news_platform/matching/matching.py",
        "src/news_platform/matching/repository.py",
        "src/news_platform/config/events.py",
        "src/news_platform/config/filters.py",
        "src/news_platform/common/processing.py",
    ]
    summary["code_sha256"] = {n: hashlib.sha256((ROOT / n).read_bytes()).hexdigest() for n in code}
    dump("summary.json", summary)
    text = f"""RÀ SOÁT SÂU KHỬ TRÙNG VÀ EVENT MATCHING — 29/11/2026

PHẠM VI VÀ BẰNG CHỨNG
Đối chiếu 28.248 RSS đã lưu: 7.503 Anh, 20.745 Việt. Đã rà lại đủ 329
cặp mà bản trước đánh dấu trùng: 285 cặp được xác nhận bằng phép so văn
bản RSS chuẩn hóa (xem thêm theo 204 nhóm tiêu đề/lead), và 44 cặp có
khác biệt được đọc đối chiếu. Đây không phải đọc thân bài của 28.248 bài.
Lượt matching dùng 563 bài trích xuất Anh–Việt và model multilingual MiniLM
đã lưu. Không tải thêm thân bài, không ghi vào Gold/dashboard đang dùng.

LỖI THẬT ĐÃ PHÁT HIỆN VÀ SỬA
- Man reported missing / Woman reported missing từng bị coi là bản sao.
- Transcript, thông báo bổ sung, bài biểu diễn bài hát khác nhau có thể bị
  gộp vì dùng chung phần giới thiệu. Đã thêm kiểm tra loại bài/chủ thể.
- Cùng tập số không đồng nghĩa cùng dữ kiện: 2 chết/3 bị thương và
  3 chết/2 bị thương phải được giữ riêng. Số được gắn với loại thương vong.
- Một câu mới trong thân bài có thể không làm cosine giảm nhiều. Bài chỉ
  giống nhau được giữ làm candidate; bản sao văn bản chuẩn hóa mới bị
  is_duplicate=True. Candidate vẫn qua lọc và trích xuất, có test A2.
- Cùng phường, loại xe, vai trò nạn nhân hay loại hiện trường không đủ
  nhận diện một vụ. Biển số che XX không được coi là mã định danh chắc chắn.
- Không lấy lại ngày báo cáo khi bộ trích xuất đã để ngày vụ việc chưa rõ.
- Kiểm tra giờ địa phương có bằng chứng rõ và mốc km để chặn ghép nhầm.
- Biển số đầy đủ + địa điểm cụ thể tạo được bằng chứng độc lập, kể cả khi
  quốc gia chưa rõ. Cặp Kashmir cùng JK01P-2583 và Baramulla đã ghép được;
  quốc gia/tỉnh vẫn giữ null, không tự điền từ nguồn báo.
- Tin quốc tế có vùng ở một phía, thành phố ở phía khác vẫn được tìm ứng
  viên khi có khóa địa điểm chung; chuẩn hóa các alias quốc gia rõ ràng.
- Gia Lai có cùng Km10+600, phường và ngày nhưng tên đường khác nhau:
  chuyển review thay vì tự tạo thêm một vụ khi gặp mâu thuẫn nhãn đường.
- Nhãn đầu vào uncertain/not_accident không tự tạo sự kiện được xác nhận.

KẾT QUẢ KHỬ TRÙNG
Trước: {summary["duplicates_before"]} bản tin bị đánh dấu trùng.
Sau: {summary["duplicates_after"]} bản sao văn bản RSS; {summary["candidates_retained"]} candidate được giữ.
{summary["previously_suppressed_now_retained"]} bài trước bị loại nay tiếp tục được xử lý. Con số này không phải
số tin tai nạn mới hay số vụ tai nạn mới. Toàn bộ hàng gốc vẫn được giữ.
Đã kiểm tra khóa canonical tồn tại, không trỏ tới một bản duplicate khác,
cùng ngôn ngữ, trong 24 giờ và cùng văn bản lead đã chuẩn hóa.

KẾT QUẢ MATCHING TRÊN BỘ TRÍCH XUẤT
563 đầu vào; sau khử trùng còn {summary["events_after_dedup"]} bài.
Batch trước: {summary["batch_before"]["new_event"]} tạo sự kiện / {summary["batch_before"]["matched"]} ghép / {summary["batch_before"]["needs_review"]} review.
Batch sau: {summary["batch_after"]["new_event"]} tạo sự kiện / {summary["batch_after"]["matched"]} ghép / {summary["batch_after"]["needs_review"]} review.
Đã xem lại các nhóm có nhiều bài và các quyết định thay đổi; bằng chứng và
phần cần xác minh được giữ trong JSON/CSV. Việc tăng/giảm số nhóm không
tự chứng minh tăng độ chính xác và không phải thống kê tai nạn thực tế.

Batch radius 48 giờ và streaming radius 24 giờ cho cùng quyết định/nhóm ở
{summary["batch_48h_stream_24h_equal"]}/{summary["events_after_dedup"]} bài. Các cấu hình này có thể khác kết quả vì cửa sổ khác nhau.
Khi dùng cùng radius 48 giờ: {summary["same_48h_config_equal"]}/{summary["events_after_dedup"]} bài cho cùng kết quả.
Đây là hai projection thử riêng trên dữ liệu đã lưu; không phải chạy lại
crawl hay broker realtime đang dùng. Không đổi lịch/cửa sổ production.

KIỂM THỬ VÀ GIỚI HẠN
{summary["tests_run"]} test: {summary["tests_passed"]} đạt, {summary["tests_skipped"]} Redis tùy chọn bỏ qua; git diff --check được chạy riêng.
Các cặp tham chiếu là ca phát triển, không phải tập kiểm định độc lập.
Còn {summary["development_same_pairs_still_unlinked"]} cặp tham chiếu cùng vụ chưa được tự ghép: cần phân biệt thiếu
thân bài/địa điểm, đầu vào còn uncertain và mâu thuẫn mô tả đường.
Hai cặp Việt có RSS ngắn không có thân bài lưu sẵn để xác nhận thêm.
Không khẳng định độ chính xác 100%. RSS giống nhau không chứng minh thân
bài chưa tải giống nhau. Kết quả này chưa được công bố vào dữ liệu sống.
Luồng A2 hiện cấu hình nguồn VI; audit EN dùng đường dẫn Silver được
truyền rõ. Đợt này không bật thêm nguồn EN vào registry realtime.

TỆP ĐỐI CHIẾU
previous_329_duplicate_pair_review.csv / .json: sổ đủ 329 cặp trước.
rss_final/candidates_retained.csv: các candidate vẫn được giữ.
event_decision_changes.json: quyết định/nhóm trước và sau.
multi_article_event_groups.json: các nhóm sự kiện có nhiều bài.
complete_batch_decisions.json: đầy đủ điểm/bằng chứng, kể cả review.
development_event_pair_checks.json: tham chiếu và các ca còn chưa ghép.
summary.json: số liệu, giới hạn và SHA256 mã nguồn.
tests_release.log: kết quả kiểm thử toàn dự án.
"""
    (OUT / "report.txt").write_text(text, encoding="utf-8")
    print(
        json.dumps(
            {
                k: v
                for k, v in summary.items()
                if k not in ("code_sha256", "stream_24h", "limitations")
            },
            ensure_ascii=False,
            indent=2,
        )
    )


if __name__ == "__main__":
    report()
