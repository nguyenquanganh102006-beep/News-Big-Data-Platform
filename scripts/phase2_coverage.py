"""Intersect the Phase 2 URL inventory with two frozen Silver versions. No inference."""
import json
import os
from pathlib import Path

import psutil


ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "docs/benchmark/phase_2"
CACHE = ROOT / "data_artifacts/p2dataset"
SNAP = ROOT / "data_artifacts/dashboard_snapshots/bilingual_20261201_101702_b5297a0d"
A2 = ROOT / "data/silver/a2/20261128-012203-02b41ba7"


def silver(db, name, path):
    db.read_parquet(str(path)).create_view("source_rows", replace=True)
    db.execute(f"""CREATE TEMP TABLE {name} AS
        SELECT sha256(coalesce(normalized_url, norm(link))) AS u,
               sha256(trim(title)) AS title_hash, accident_label AS label,
               is_duplicate AS dup FROM source_rows""")
    count, unique = db.execute(f"SELECT count(*), count(DISTINCT u) FROM {name}").fetchone()
    if count != unique:
        raise ValueError(f"{name} is not one row per normalized URL")
    return count


def pct(n, d):
    return f"{n / d:.2%}".replace(".", ",") if d else "—"


def num(n):
    return f"{n:,}".replace(",", ".")


def table(db, inventory):
    db.read_parquet(str(CACHE / "uniq.parquet")).create_view("bronze")
    query = """
        SELECT coalesce(b.lang,'Tổng'), count(*), count(s.u), count(a.u),
           count(*) FILTER (a.u IS NOT NULL AND s.u IS NULL),
           count(*) FILTER (s.u IS NOT NULL AND s.title_hash = b.title),
           count(*) FILTER (s.dup),
           count(*) FILTER (NOT s.dup AND s.label='accident'),
           count(*) FILTER (NOT s.dup AND s.label='not_accident'),
           count(*) FILTER (NOT s.dup AND s.label='uncertain'),
           count(*) FILTER (NOT a.dup AND a.label='accident'),
           count(*) FILTER (NOT a.dup AND a.label IN ('accident','not_accident','uncertain'))
        FROM bronze b LEFT JOIN published s ON s.u=b.u LEFT JOIN catalog a ON a.u=b.u
        GROUP BY ROLLUP(b.lang) ORDER BY b.lang DESC NULLS LAST
    """
    coverage, labels, reference = [], [], []
    for lang, n, s, a, extra, same, dup, yes, no, review, ayes, labeled in db.execute(query).fetchall():
        if n != (inventory["urls"] if lang == "Tổng" else inventory["languages"][lang]):
            raise ValueError("URL inventory mismatch")
        total = yes + no + review
        if total + dup != s:
            raise ValueError("unaccounted Silver label")
        coverage.append(f"| {lang} | {num(n)} | {num(s)} | {pct(s,n)} | {num(same)} | "
                        f"{num(a)} | {num(extra)} | {num(n-s-extra)} |")
        labels.append(f"| {lang} | {num(dup)} | {num(total)} | {pct(total,n)} | {num(yes)} | "
                      f"{num(no)} | {num(review)} | {pct(review,total)} | **{pct(yes,total)}** |")
        reference.append(f"| {lang} | {num(labeled)} | {num(ayes)} | {pct(ayes,labeled)} |")
    return tuple("\n".join(rows) for rows in (coverage, labels, reference))


def main():
    proc = psutil.Process()
    if hasattr(proc, "cpu_affinity"):
        proc.cpu_affinity([proc.cpu_affinity()[-1]])
    proc.nice(psutil.BELOW_NORMAL_PRIORITY_CLASS if os.name == "nt" else 10)
    os.environ.update(POLARS_MAX_THREADS="1", OPENBLAS_NUM_THREADS="1", OMP_NUM_THREADS="1")
    import duckdb
    from preprocessors.utils import dedup_normalize_article_url

    snapshot = json.loads((SNAP / "manifest.json").read_bytes())
    inventory = json.loads((OUT / "extended/inventory.json").read_bytes())
    if inventory["cut"] != json.loads((CACHE / "cut.json").read_bytes())[0]:
        raise ValueError("different inventory cut")
    with duckdb.connect(config={"threads": "1", "memory_limit": "220MB"}) as db:
        db.create_function("norm", dedup_normalize_article_url, ["varchar"], "varchar", null_handling="special")
        published = silver(db, "published", SNAP / "articles.parquet")
        catalog = silver(db, "catalog", A2 / "catalog.parquet")
        coverage, labels, reference = table(db, inventory)
    report = f"""# Độ phủ nhãn tai nạn trên Bronze

**Chưa xác định được tỷ lệ tin tai nạn của toàn kho.** Hai bản Silver cũ chỉ quan sát được một phần URL. Tin chưa xử lý và tin chưa rõ nhãn đều có thể chứa vụ tai nạn.

## Phạm vi đối chiếu

- [Kiểm kê Bronze](extended/inventory.json) chốt lúc `{inventory['cut']}`. Mỗi URL chuẩn có tiêu đề hợp lệ được tính một lần, theo cùng quy tắc chọn bản ghi của Phase 2. Ngôn ngữ lấy từ bản ghi Bronze đại diện và có thể do cấu hình nguồn quy định.
- Silver công bố `{snapshot['run_id']}` lúc `{snapshot['published_at']}` có {num(published)} URL. Catalog A2 `{A2.name}` có {num(catalog)} URL. Hai phiên bản khác nhau về phạm vi và bộ lọc.
- Ghép bằng SHA-256 của URL chuẩn. Nếu Silver thiếu `normalized_url`, áp dụng hàm chuẩn hóa dự án cho `link`. Cột trùng tiêu đề so thêm SHA-256 sau khi bỏ khoảng trắng hai đầu. Cùng URL và tiêu đề vẫn có thể khác mô tả, thân bài hoặc phiên bản xử lý.

| Ngôn ngữ | Bronze | Có trong Silver công bố | Độ phủ URL | Cùng URL và tiêu đề trong Silver | Có trong catalog A2 | Chỉ có ở A2 | Thiếu cả hai |
|---|---:|---:|---:|---:|---:|---:|---:|
{coverage}

## Nhãn Silver công bố trong phần giao với Bronze

Mẫu số của tỷ lệ tai nạn là các URL có nhãn sau khi loại bản sao nội dung theo Silver, bao gồm cả nhóm chưa rõ. Tỷ lệ có nhãn lấy mẫu số là toàn bộ URL Bronze cùng hàng. Số URL trùng lặp phản ánh kết quả khử trùng trong bản Silver cũ.

| Ngôn ngữ | Bản sao | Có nhãn sau khử trùng | Tỷ lệ có nhãn | Tai nạn | Ngoài phạm vi | Chưa rõ | Tỷ lệ chưa rõ | Tỷ lệ tai nạn |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
{labels}

Tỷ lệ chưa rõ cao ở nhóm tiếng Anh khiến so sánh trực tiếp giữa hai nhóm ngôn ngữ dễ sai lệch. Đây là tỷ lệ gán nhãn bài viết, chưa có nhãn chuẩn độc lập để đo độ chính xác hoặc tỷ lệ bỏ sót. Một vụ có thể xuất hiện trên nhiều URL.

## Catalog A2 cũ trong phần giao với Bronze

Chỉ tính ba nhãn `accident`, `not_accident` và `uncertain` sau khi loại bản sao và video bỏ qua. Không cộng các số này vào Silver công bố vì hai tập có URL chung.

| Ngôn ngữ | Có nhãn sau khử trùng | Tai nạn | Tỷ lệ tai nạn |
|---|---:|---:|---:|
{reference}

## Tái lập

Sau bước `profile` của `scripts.phase2_dataset`, chạy `python -m scripts.phase2_coverage` từ thư mục dự án với `PYTHONPATH=src`. Cần bản kiểm kê đã khóa, tệp cục bộ `data_artifacts/p2dataset/uniq.parquet`, `cut.json` và hai phiên bản Silver kể trên. Phép đối chiếu chỉ đọc dữ liệu có sẵn, không phân loại lại.
"""
    (OUT / "coverage.md").write_text(report, encoding="utf-8", newline="\n")


if __name__ == "__main__":
    main()
