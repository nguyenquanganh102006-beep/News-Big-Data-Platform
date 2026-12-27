"""Rebuild Phase 2 comparison tables from measured runs, without launching any jobs."""
import argparse
import csv
import json
from math import isfinite
from pathlib import Path
from statistics import mean


ROOT = Path(__file__).resolve().parents[1] / "docs/benchmark/phase_2"
ENGINES = ("B0", "B1", "B2", "B3")
LOADS = ("normal", "stress")
STAGES = {
    "read": "Đọc", "prepare": "Chuẩn bị", "reuse": "Tái dùng\nSilver",
    "filter_extract": "Lọc và\ntrích xuất", "dedup": "Khử trùng", "matching": "Ghép vụ",
    "reconcile": "Đối soát", "writes": "Ghi", "commit_publish_other": "Công bố\nvà khác",
}
INK, MUTED, TEAL, AMBER = "#142f42", "#526b7a", "#00796e", "#b8540a"


def load(folder):
    records = {}
    for filename in sorted((folder / "raw").glob("B*.json")):
        r = json.loads(filename.read_bytes())
        key = (r["workload"], r["engine"], r["run"])
        if key[0] not in LOADS or key[1] not in ENGINES or key[2] not in (1, 2) or key in records:
            raise ValueError(f"Unexpected or duplicate run {filename}")
        records[key] = r
    if not records:
        raise ValueError("No Phase 2 runs found")
    return records


def status(r, reference):
    if not r:
        return "missing"
    if not r.get("ok"):
        return "failed"
    audit = r.get("audit") or {}
    if not audit.get("valid") or not audit.get("sha256") or not r.get("snapshot"):
        return "invalid"
    if not reference:
        return "no_baseline"
    if r["snapshot"] != reference["snapshot"]:
        return "different_input"
    if audit != reference["audit"]:
        return "different_output"
    return "ok"


def metrics(r):
    if not r:
        return {}
    results = {key: r.get(key) for key in ("seconds", "throughput", "startup_s", "setup_s",
                                           "startup_cpu_s", "new_keys")}
    if r.get("seconds") is not None and r.get("startup_s") is not None:
        results["seconds_with_startup"] = r["seconds"] + r["startup_s"]
    for section in ("resources", "engine_stats", "rows", "stages", "storage"):
        for name, value in (r.get(section) or {}).items():
            if type(value) in (int, float):
                results[f"{section}.{name}"] = value
    if r.get("ok") and "rows" in r:
        rows = r["rows"]
        for key in ("content_dedup", "reuse", "filtering", "extraction", "matching"):
            results["rows." + key] = rows.get(key, 0)
        if rows.get("reuse"):
            results["silver_reuse_pct"] = 100 * (1 - rows.get("filtering", 0) / rows["reuse"])
    if any(v is not None and not isfinite(v) for v in results.values()):
        raise ValueError("Nonfinite result")
    return results


def summarize(folder):
    records = load(folder)
    averages = {}
    report = [
        "# Kiểm tra tính tương đương của Batch A2", "",
        "Mỗi tải cần hai lượt B0 cùng trạng thái đầu vào, cùng đầu ra và đều vượt kiểm tra nội bộ. "
        "Một cặp chỉ được đưa vào biểu đồ khi cả hai lượt đều khớp B0. Bảng CSV vẫn giữ các giá trị "
        "đo được của lượt bị loại và để trống trung bình nếu cặp chưa đạt.", "",
        "Kiểm tra sau khi đóng cơ sở dữ liệu bao gồm checkpoint, fingerprint, nhãn lọc, "
        "trường trích xuất, trạng thái trùng và khóa bài gốc, tập bài của từng vụ, bài chờ duyệt, "
        "thương vong và bằng chứng ghép vụ. Khóa so sánh sự kiện là danh sách khóa bài đã sắp xếp. "
        "SHA-256 tổng hợp các mã băm từng nhóm theo quy tắc Phase 0.2. "
        "Phép kiểm này đo sự nhất quán với B0, chưa xác nhận độ chính xác của tin so với thực tế.", "",
    ]
    with (folder / "summary.csv").open("w", encoding="utf8", newline="") as out:
        csvout = csv.writer(out, lineterminator="\n")
        csvout.writerow(["workload", "engine", "eligible", "status_1", "status_2", "metric",
                         "run_1", "run_2", "mean", "abs_diff"])
        for load_name in LOADS:
            ref = records.get((load_name, "B0", 1))
            if any(status(records.get((load_name, "B0", i)), ref) != "ok" for i in (1, 2)):
                ref = None
            report.extend([f"## {load_name.title()}", ""])
            if ref:
                a = ref["audit"]
                c = a["counts"]
                report.extend([
                    f"- SHA-256 trạng thái sau Streaming `{ref['snapshot']}`",
                    f"- SHA-256 đầu ra B0 `{a['sha256']}`",
                    f"- Silver có {c['silver_rows']} bài. Sau loại bản trùng, số bài từng nhãn là "
                    + ", ".join(f"{v} {k}" for k, v in sorted(c["retained_labels"].items())) + ".",
                    f"- Trong {c['gold_articles']} bài Gold, {c['assigned']} bài thuộc "
                    f"{c['events']} vụ và {c['pending_reviews']} bài chờ duyệt.", "",
                    "| Nhóm dữ liệu B0 | Số dòng | SHA-256 |", "|---|---:|---|",
                ])
                for name, d in sorted(a["digests"].items()):
                    report.append(f"| {name} | {d['rows']} | `{d['sha256']}` |")
            else:
                report.append("Chưa có hai lượt B0 hợp lệ và nhất quán để làm mốc.")
            report.extend(["", "| Cấu hình | Lượt 1 | Lượt 2 | Đủ điều kiện |",
                           "|---|---|---|---|"])
            for engine in ENGINES:
                pair = [records.get((load_name, engine, i)) for i in (1, 2)]
                statuses = [status(run, ref) for run in pair]
                valid = statuses == ["ok", "ok"]
                report.append(f"| {engine} | {statuses[0]} | {statuses[1]} | {'Có' if valid else 'Không'} |")
                m1, m2 = map(metrics, pair)
                for name in sorted({"seconds", "throughput"} | m1.keys() | m2.keys()):
                    x, y = m1.get(name), m2.get(name)
                    avg = diff = None
                    if valid and None not in (x, y):
                        avg, diff = mean([x, y]), abs(x - y)
                        averages[load_name, engine, name] = avg
                    csvout.writerow([load_name, engine, valid, *statuses, name, x, y, avg, diff])
            report.append("")
    report.append("Các mã gồm `ok` (khớp B0), `missing` (thiếu lượt), `failed` (lỗi thực thi), "
                  "`invalid` (thiếu bằng chứng hoặc kiểm tra nội bộ thất bại), `no_baseline` "
                  "(thiếu mốc), `different_input` (khác trạng thái) và `different_output` (khác kết quả).")
    (folder / "correctness.md").write_text("\n".join(report) + "\n", encoding="utf8")
    return averages


def charts(folder, averages):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.colors import PowerNorm
    from matplotlib.patches import Patch
    from matplotlib.ticker import MaxNLocator

    def start(title, width, panels):
        fig, axes = plt.subplots(1, panels, figsize=(width, 5.5), squeeze=False)
        fig.subplots_adjust(left=.09, right=.97, wspace=.28, top=.74, bottom=.18)
        fig.text(.045, .925, "A2    /    PHASE 2     •     BATCH", color=TEAL, fontsize=10, weight="bold")
        fig.text(.045, .82, title, color=INK, fontsize=19, weight="bold")
        fig.text(.045, .05, "Trung bình hai lượt khớp B0. Dấu — biểu thị thiếu số liệu hợp lệ.",
                 color=MUTED, fontsize=10)
        for ax in axes[0]:
            ax.spines[:].set_visible(False)
            ax.tick_params(length=0, colors=MUTED, pad=7)
        return fig, axes[0]

    def save(fig, name):
        fig.savefig(folder / (name + ".png"), dpi=150, facecolor="white")
        plt.close(fig)

    def bars(title, filename, panels):
        fig, axes = start(title, 12.5, len(panels))
        fig.legend(handles=[Patch(color=TEAL, label="Normal"), Patch(color=AMBER, label="Stress")],
                   loc="upper right", bbox_to_anchor=(.975, .97), frameon=False, ncol=2)
        for ax, (key, label, divisor) in zip(axes, panels):
            ax.set_title(label, color=INK, fontsize=11, weight="bold", pad=12)
            ax.set_yticks(range(4), labels=ENGINES, color=INK, weight="bold")
            ax.set_ylim(3.5, -.5)
            ax.set_axisbelow(True)
            ax.grid(axis="x", color="#dbe6ea")
            ax.xaxis.set_major_locator(MaxNLocator(nbins=4))
            max_value = 0
            for i, engine in enumerate(ENGINES):
                for load_name, offset, color in zip(LOADS, (-.17, .17), (TEAL, AMBER)):
                    value = averages.get((load_name, engine, key))
                    if value is not None:
                        value /= divisor
                        max_value = max(value, max_value)
                        ax.barh(i + offset, value, color=color, height=.28)
                    text = f"{value:.2f}".replace(".", ",") if value is not None else "—"
                    ax.annotate(text, (value or 0, i + offset), xytext=(4, 0), textcoords="offset points",
                                va="center", color=INK, fontsize=9)
            ax.set_xlim(0, 1.37 * max_value or 1)
        save(fig, filename)

    bars("Thời gian Batch và tốc độ xử lý", "performance", [
        ("seconds", "Batch đầu cuối (giây)", 1),
        ("seconds_with_startup", "Gồm khởi động (giây)", 1),
        ("throughput", "Bài mới hoàn tất mỗi giây", 1)])
    bars("Chi phí CPU và bộ nhớ", "resources", [
        ("resources.cpu_s", "CPU (giây)", 1), ("resources.cpu_pct", "Sử dụng 4 CPU (%)", 1),
        ("resources.peak_bytes", "Bộ nhớ đỉnh (GiB)", 2**30)])

    fig, (ax,) = start("Thời gian từng bước trong Batch (giây)", 13, 1)
    fig.subplots_adjust(left=.115, bottom=.22)
    keys = [(load, engine) for load in LOADS for engine in ENGINES]
    matrix = [[averages.get((load, engine, "stages." + k), float("nan")) for k in STAGES]
              for load, engine in keys]
    peak = max((v for row in matrix for v in row if isfinite(v)), default=1)
    norm = PowerNorm(gamma=.5, vmin=0, vmax=peak or 1)
    ax.imshow(matrix, cmap="GnBu", norm=norm, aspect="auto")
    ax.set_yticks(range(len(keys)), labels=[f"{load.title()}  {engine}" for load, engine in keys])
    ax.set_xticks(range(len(STAGES)), labels=list(STAGES.values()))
    ax.axhline(3.5, color="white", lw=4)
    for y, row in enumerate(matrix):
        for x, v in enumerate(row):
            label = ("<0,01" if 0 < v < .01 else f"{v:.2f}".replace(".", ",")) if isfinite(v) else "—"
            ax.text(x, y, label, ha="center", va="center", fontsize=10,
                    color="white" if isfinite(v) and norm(v) > .7 else INK)
    save(fig, "stages")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--folder", type=Path, default=ROOT)
    folder = parser.parse_args().folder
    charts(folder, summarize(folder))
