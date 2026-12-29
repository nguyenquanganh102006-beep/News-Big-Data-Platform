"""Summarize isolated identity audits; no live data publication."""

from collections import Counter
import hashlib
import json
from pathlib import Path
import shutil
import subprocess

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "data_artifacts/bilingual_identity_20261129"


def main():
    rss = json.loads((OUT / "rss_corpus/summary.json").read_text(encoding="utf-8"))
    before = json.loads((OUT / "baseline_final/summary.json").read_text(encoding="utf-8"))
    after = json.loads((OUT / "verified/summary.json").read_text(encoding="utf-8"))
    pairs = json.loads((OUT / "manual_event_pair_checks.json").read_text(encoding="utf-8"))
    decisions = json.loads((OUT / "verified/batch_decisions.json").read_text(encoding="utf-8"))
    release_log = ROOT / "identity_tests_release.log"
    archived_log = OUT / "tests.log"
    b = (release_log if release_log.is_file() else archived_log).read_bytes()
    log = b.decode("utf-16" if b.startswith(b"\xff\xfe") else "utf-8", errors="replace")
    if "Ran 364 tests" not in log or "OK (skipped=5)" not in log:
        raise ValueError("Final full test suite has not passed")
    if release_log.is_file():
        shutil.copyfile(release_log, archived_log)
    summary = {
        "rss": rss,
        "event_input": after["input"],
        "event_after_dedup": after["retained"],
        "before": {k: before["batch"][k] for k in ("new_event", "matched", "needs_review")},
        "after": {k: after["batch"][k] for k in ("new_event", "matched", "needs_review")},
        "shared_config_batch_stream_equal": after["batch_stream_same_decisions_and_groups"],
        "audit_radius_hours": 48,
        "production_stream_radius_unchanged": True,
        "review_reason_counts": dict(
            Counter(
                r
                for v in decisions.values()
                if v["decision"] == "needs_review"
                for r in v.get("reasons", [])
            )
        ),
        "development_pair_checks": len(pairs),
        "known_same_event_pairs_not_automatically_linked": sum(
            r["expected"] == "same_event" and not r["predicted_same_group"] for r in pairs
        ),
        "tests": {"run": 364, "passed": 359, "skipped": 5},
        "baseline_commit": subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True
        ).strip(),
        "article_page_requests": 0,
        "gold_published": False,
        "dashboard_published": False,
        "limitations": [
            "RSS duplicate checks cannot establish equality of unseen bodies.",
            "Event pair references are selected development cases, not held-out accuracy labels.",
            "Production window settings were not changed; parity uses a common 48-hour audit radius.",
            "Source-conflict flag for VI324 is injected from manual audit findings equally into both test inputs; no production article-ID rule.",
            "Timing measurements are single audit runs with background processes, not a controlled speed benchmark.",
        ],
    }
    files = [
        "src/news_platform/preprocessing/content_dedup.py",
        "src/news_platform/config/filters.py",
        "src/news_platform/matching/profile.py",
        "src/news_platform/matching/location.py",
        "src/news_platform/matching/adapter.py",
        "src/news_platform/matching/matching.py",
        "src/news_platform/matching/repository.py",
        "src/news_platform/matching/aggregation.py",
        "src/news_platform/config/events.py",
        "src/news_platform/common/processing.py",
    ]
    summary["code_sha256"] = {
        name: hashlib.sha256((ROOT / name).read_bytes()).hexdigest() for name in files
    }
    (OUT / "summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    report = f"""KHỬ TRÙNG VÀ EVENT MATCHING ANH–VIỆT — 29/11/2026

Đã sửa logic dùng chung trong pipeline; chưa ghi vào Gold/dashboard đang dùng.
Không tải thêm thân bài. Mọi database thử nằm trong thư mục báo cáo này.

1. KHỬ TRÙNG
Giữ cửa sổ 24 giờ và ngưỡng cosine 0,85. So sánh tiêu đề/lead cùng thân bài
đã lưu khi có; không coi thiếu thân bài là bằng nhau với một thân bài có sẵn.
Giữ lại bản tin đổi số liệu, ngày, địa điểm hoặc phủ định, thay vì xóa như bản
sao. Chuẩn hóa số viết tiếng Anh (five/5) và bỏ footer syndication chứa số
kênh. Không cho thân bài/đoạn quảng cáo chung lấn át khác biệt tiêu đề/lead.
Tất cả hàng dữ liệu gốc vẫn được giữ; đầu ra chỉ thêm dấu trùng và bài gốc.
Chia ứng viên theo chữ ký dữ kiện trước khi tính cosine; dùng sparse dot
trên vector TF-IDF đã chuẩn hóa L2 để tránh chuẩn hóa lặp từng cặp.

Đã chạy toàn bộ {rss["input"]:,} RSS: 7.503 Anh và 20.745 Việt.
Trước: {rss["baseline"]["duplicates"]} đánh dấu trùng, {rss["baseline"]["retained"]} giữ lại.
Sau: {rss["optimized"]["duplicates"]} đánh dấu trùng, {rss["optimized"]["retained"]} giữ lại.
Có {rss["previously_suppressed_now_retained"]} bài trước bị đánh dấu trùng nay giữ lại.
Đồng thời phát hiện thêm 1 bản sao RSS sau chuẩn hóa footer; chênh lệch ròng
là giữ thêm 15 bài. Không xem 16 bài giữ lại là 16 tin tai nạn bị bỏ sót.
Đây không phải số bài tai nạn mới hoặc số lỗi được xác nhận. RSS giống nhau
chưa chứng minh thân bài chưa tải giống nhau. Xem CSV đối chiếu từng bài.

2. EVENT MATCHING
Địa điểm quốc tế dùng quốc gia + vùng/thành phố; không gán tỉnh Việt Nam giả.
Phục hồi các trường này từ payload khi đọc lại DuckDB. Chuẩn hóa tên đường
giữa trường trích xuất và nội dung (đường Lê Quang Đạo/Lê Quang Đạo), mã
Interstate/I. Khác quốc gia, vùng, thành phố, đường hoặc ngày là bằng chứng
chặn ghép. Giữ nguyên nguyên tắc không cộng số thương vong giữa các bài.
Không dùng mẫu xe như VF3 làm mã định danh độc nhất của vụ tai nạn.
Không lấy ngày xuất bản ở múi giờ Việt Nam làm ngày xảy ra cho tin quốc tế.
Giữ các trường hợp thiếu/mâu thuẫn ở review; hiểu flag thay đổi thương vong
để xóa số cũ khi chưa rõ, nhưng vẫn giữ số người sống bị thương đã xác nhận.
Migration DuckDB cho phép province=null, giữ nguyên liên kết cũ; đã thử cả
schema cũ có index và foreign key. Batch/stream đều dùng cơ chế này.

Đã thử model multilingual MiniLM đã lưu trên đủ 563 bài: 206 Anh, 357 Việt.
Sau khử trùng còn 560 bài. Các hàng ngoài phạm vi/nhiều vụ vẫn được đếm
trong đầu vào kiểm thử để xác nhận chúng chuyển review, không tạo sự kiện.
Trước: {summary["before"]["new_event"]} tạo sự kiện, {summary["before"]["matched"]} ghép, {summary["before"]["needs_review"]} review.
Sau: {summary["after"]["new_event"]} tạo sự kiện, {summary["after"]["matched"]} ghép, {summary["after"]["needs_review"]} review.
Trong đó 16 tin Anh đủ dữ kiện nay tạo được sự kiện; 187 tin Anh còn review.
Một bài thân tin nghi lẫn vụ khác được gắn cờ thủ công trong dữ liệu thử và
giữ review; không có quy tắc production dựa vào ID bài này.
Hai luồng cho cùng quyết định/nhóm ở {summary["shared_config_batch_stream_equal"]}/560 bài
với cấu hình kiểm tra chung radius=48 giờ. Không đổi lịch hay cửa sổ của
streaming đang dùng; đây không phải cam kết mọi cấu hình sẽ cho cùng kết quả.

3. KIỂM CHỨNG VÀ GIỚI HẠN
364 test: 359 đạt, 5 Redis tùy chọn bỏ qua. Có 22 test mới về identity.
Đã xem các nhóm ghép nhiều bài và các trường hợp quyết định thay đổi.
21 cặp phát triển được lưu để đối chiếu, gồm 3 cặp cùng vụ chưa tự ghép được
do thiếu địa điểm/bằng chứng. Không dùng chúng làm số đo accuracy độc lập.
Phần lớn review do thiếu tỉnh/địa điểm, nhiều vụ trong một bài hoặc thiếu
thông tin vụ việc. Đếm lý do có thể trùng nhau vì một bài có nhiều lý do.
Không khẳng định độ chính xác 100%, không coi null là 0.
Số đo thời gian trong JSON là thời gian một lượt audit có tác vụ nền chạy
cùng, không dùng để tuyên bố nhanh hơn bao nhiêu lần.

TỆP ĐỐI CHIẾU
rss_corpus/summary.json, *_duplicates.csv, previously_suppressed_now_retained.csv
verified/batch_decisions.json, stream_decisions.json, batch.duckdb, stream.duckdb
manual_event_pair_checks.json, tests.log, summary.json
"""
    (OUT / "report.txt").write_text(report, encoding="utf-8")
    print(
        json.dumps(
            {
                k: v
                for k, v in summary.items()
                if k
                in ("before", "after", "tests", "known_same_event_pairs_not_automatically_linked")
            },
            ensure_ascii=False,
        )
    )


if __name__ == "__main__":
    main()
