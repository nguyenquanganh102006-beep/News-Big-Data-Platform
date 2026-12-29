"""Read-only Gold benchmark reporting. All outputs go to a fresh snapshot."""
import argparse
import csv
import json
import math
from collections import defaultdict
from datetime import datetime, timezone
from html import escape
from pathlib import Path
from statistics import median

HERE = Path(__file__).resolve().parent
COHORT = ("mode", "isolation", "resource_config", "config_hash", "session")
STORE = ("database", "dataset", "dataset_hash")
CELL = STORE + ("workload", "scenario", "concurrency")
METRICS = """
articles_s events_s transactions_s queries_s latency_p50_ms latency_p95_ms latency_p99_ms
new_event_p95_ms matched_p95_ms review_p95_ms revision_ms reconcile_ms reprocess_ms late_ms overlay_ms writer_p95_ms operations_s logical_mutations
initial_articles initial_events query_ms materialize_ms prepare_ms candidates_avg recovery_s startup_s storage_bytes index_bytes
cpu_avg_cores cpu_peak_cores cpu_seconds memory_peak_bytes disk_read_bytes disk_write_bytes
swap_peak_bytes oom_events throttled_us resource_samples resource_seconds
""".split()
COLORS = {"duckdb": "#00796b", "postgres": "#2363a3", "mongodb": "#a95308"}
NA = "N/A"


def read_records(folder):
    for file in sorted(folder.rglob("*.json")):
        data = json.loads(file.read_bytes())
        if not isinstance(data, dict) or data.get("workload") not in {f"D{i}" for i in range(7)}:
            continue
        missing = set((*COHORT, *CELL, "repetition", "status")) - data.keys() - {"session"}
        if missing:
            raise ValueError(f"{file} missing {sorted(missing)}")
        meta = {k: v for k, v in data.items() if not isinstance(v, (dict, list))}
        meta["file"] = file.relative_to(folder).as_posix()
        meta.setdefault("session", file.parent.parent.name)
        if meta["mode"] == "resume":
            meta["mode"] = "official"
        metrics = data.get("metrics") or {}
        yield {**{k: v for k, v in metrics.items() if not isinstance(v, (dict, list))}, **meta}


def group(rows, fields):
    groups = defaultdict(list)
    for row in rows:
        groups[tuple(row[k] for k in fields)].append(row)
    return groups


def success(row):
    return (row["status"] == "passed" and row.get("correctness") is True
            and row.get("error_count") == 0 and not row.get("oom_events"))


def numeric(value):
    return type(value) in (int, float) and math.isfinite(value)


def summarize(rows, official):
    """One row per workload cell. Fail closed on missing, mixed or repeated trials."""
    references = group([r for r in rows if r["workload"] == "D0"], STORE)
    result = []
    for key, trials in group(rows, CELL).items():
        cell = dict(zip(CELL, key))
        gates = references.get(key[:len(STORE)], [])
        d0 = (bool(gates) and all(success(r) and r["repetition"] == 1 for r in gates)
              and len({(r["scenario"], r["concurrency"]) for r in gates}) == len(gates))
        measured = [r for r in trials if r["repetition"] > 0]
        reps = sorted(r["repetition"] for r in trials)
        expected = [1] if cell["workload"] == "D0" else [0, 1, 2, 3]
        errors = sum(not success(r) for r in trials)
        if not d0:
            status = "D0 thiếu hoặc lỗi"
        elif errors:
            status = "Lỗi"
        elif len(set(reps)) != len(reps):
            status = "Trùng lượt"
        elif not measured or (official and reps != expected):
            status = "Chưa đủ lượt"
        elif cell["database"] not in COLORS:
            status = "Ngoài phạm vi"
        else:
            status = "Đạt" if official else "Sơ bộ"
        cell.update(status=status, d0=d0, attempts=len(trials), failures=errors,
                    repetitions=len(measured), warmups=reps.count(0))
        for metric in METRICS:
            values = [r.get(metric) for r in measured]
            if status in ("Đạt", "Sơ bộ") and all(map(numeric, values)):
                cell[metric] = median(values)
                cell[metric + "_min"] = min(values)
                cell[metric + "_max"] = max(values)
        result.append(cell)
    order = {"S": 0, "M": 1, "L": 2}
    return sorted(result, key=lambda r: (r["workload"], order.get(r["dataset"], 3),
                                         r["scenario"], r["concurrency"], r["database"]))


def write_csv(path, rows, required):
    columns = list(dict.fromkeys([*required, *(k for row in rows for k in row)]))
    with path.open("x", newline="", encoding="utf-8-sig") as f:
        writer = csv.DictWriter(f, fieldnames=columns)
        writer.writeheader()
        for row in rows:
            writer.writerow({k: row[k] if row.get(k) is not None else NA for k in columns})


def fmt(number):
    return f"{number:,.4g}" if numeric(number) else NA


def label(row):
    return (f"{row['workload']} · {row['dataset']} · {row['scenario']} · "
            f"{row['concurrency']} · {row['database']}")


def chart(path, title, values):
    """Plain SVG keeps the offline reporter independent of GUI and numerical stacks."""
    width = max(360, max(len(label(r)) for r, _ in values) * 9)
    ceiling = max(v for _, v in values) or 1
    svg = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{width+620}" height="{58+len(values)*28}">',
           '<rect width="100%" height="100%" fill="white"/>',
           '<g fill="#142d44" font-family="Arial, sans-serif" font-size="14">',
           f'<text x="16" y="26" font-size="17" font-weight="bold">{escape(title)}</text>']
    for i, (row, value) in enumerate(values):
        y = 56 + 28*i
        w = 510 * value / ceiling
        color = COLORS.get(row["database"], "#657285")
        svg.extend([f'<text x="16" y="{y}">{escape(label(row))}</text>',
                    f'<rect x="{width}" y="{y-14}" width="{w:.2f}" height="17" fill="{color}"/>',
                    f'<text x="{width+w+8:.2f}" y="{y}">{fmt(value)}</text>'])
    path.write_text("\n".join(svg + ["</g></svg>"]), encoding="utf8")


PLOTS = [
    ("D1", "articles_s", "Ghi bài · bài/s"),
    ("D2", "latency_p95_ms", "Truy xuất ứng viên · P95 ms"),
    ("D3", "latency_p95_ms", "Cập nhật và đối soát · P95 ms"),
    ("D4", "queries_s", "Đọc đồng thời · truy vấn/s"),
    ("D5", "latency_p95_ms", "Quy mô dữ liệu · P95 ms"),
    ("D123456", "cpu_avg_cores", "CPU trung bình · lõi"),
    ("D123456", "memory_peak_bytes", "RAM đỉnh · MiB"),
    ("D123456", "storage_bytes", "Dung lượng · MiB"),
    ("D123456", "index_bytes", "Chỉ mục · MiB"),
    ("D6", "recovery_s", "Phục hồi · giây"),
    ("D06", "failures", "Kiểm tra tính đúng và phục hồi · lượt lỗi"),
]


def report(results, out):
    records = list(read_records(results))
    dest = out / datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    dest.mkdir(parents=True, exist_ok=False)
    write_csv(dest/"runs.csv", records, (*COHORT, *CELL, "repetition", "status", "correctness",
                                         "error_count", *METRICS))
    lines = ["# Phase 4 · Gold Database", "", f"{len(records)} lượt đã ghi, kể cả khởi động và lỗi.",
             "", "[Từng lượt](runs.csv) · [Trung vị, nhỏ nhất và lớn nhất](summary.csv)", "",
             "Chỉ nhóm official cô lập qua D0, một lượt khởi động và ba lượt đo đúng mới đủ điều kiện "
             "so sánh. Các phân vị là trung vị của phân vị từng lượt. D0 chỉ kiểm tra một lần. "
             "Số 0 ở cột lỗi chưa đủ để chứng minh tính tương đương nếu thiếu lượt.", "",
             "N/A khi chỉ số không áp dụng, không đo được ở mọi lượt hoặc nhóm chưa hợp lệ. "
             "Không gộp cấu hình hay checksum khác nhau. Cassandra đang ở mức khảo sát, ngoài xếp hạng. "
             "Báo cáo này không tự động chọn database.", ""]
    summary = []
    for i, (key, rows) in enumerate(group(records, COHORT).items(), 1):
        mode, isolation, resources, config, session = key
        official = mode == "official" and isolation == "OFFICIAL_ISOLATED"
        cells = summarize(rows, official)
        summary.extend({**dict(zip(COHORT, key)), **cell} for cell in cells)
        lines += [f"## {session} · {mode} · {isolation}", "", f"{resources} · `{config}`", ""]
        if not official:
            lines += ["Số liệu sơ bộ, không dùng để xếp hạng.", ""]
        lines += ["| Kịch bản · số luồng đọc · DB | SHA dữ liệu | Đo | Lỗi | Trạng thái | Bài/s | Truy vấn/s | P95 ms | Phục hồi s |",
                  "|---|---|---:|---:|---|---:|---:|---:|---:|"]
        for r in cells:
            lines.append(f"| {label(r)} | {r['dataset_hash'][:12]} | {r['repetitions']} | {r['failures']} | "
                         f"{r['status']} | {fmt(r.get('articles_s'))} | {fmt(r.get('queries_s'))} | "
                         f"{fmt(r.get('latency_p95_ms'))} | {fmt(r.get('recovery_s'))} |")
        lines.append("")
        for families, metric, name in PLOTS:
            subset = [r for r in cells if r["workload"][1:] in families[1:] and metric in r]
            if families == "D5" and not subset:
                # A compact matrix may derive D5 directly from matched D1-D4 probes.
                probes = [r for r in cells if r["workload"] in ("D1", "D2", "D3", "D4") and metric in r]
                for comparable in group(probes, ("database", "workload", "scenario", "concurrency")).values():
                    if len({r["dataset"] for r in comparable}) > 1:
                        subset.extend(comparable)
            if not subset:
                continue
            factor = 2**20 if metric.endswith("_bytes") else 1
            filename = f"{i}-{families}-{metric}.svg"
            chart(dest/filename, f"{name} · {isolation}", [(r, r[metric]/factor) for r in subset])
            lines += [f"![{name}]({filename})", ""]
    write_csv(dest/"summary.csv", summary, (*COHORT, *CELL, "status", "d0", "attempts", "failures",
              "warmups", "repetitions", *(k + s for k in METRICS for s in ("", "_min", "_max"))))
    (dest/"report.md").write_text("\n".join(lines)+"\n", encoding="utf8")
    return dest


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results", type=Path, default=HERE/"results")
    parser.add_argument("--out", type=Path, default=HERE/"reports")
    args = parser.parse_args()
    print(report(args.results, args.out))
