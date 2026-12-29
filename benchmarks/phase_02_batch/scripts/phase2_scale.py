"""Offline v2 report. Never merge runs from the previous Phase 2 configuration."""
import argparse
import csv
import json
from math import isclose, isfinite
from pathlib import Path
from statistics import mean

from scripts.phase2_summary import ENGINES, INK, MUTED, ROOT, metrics, status

DEST = ROOT / "v2"
LOADS = {"normal": "Normal", "stress": "Backlog Stress", "high": "High Load", "extreme": "Extreme Load"}
STAGES = {
    "read": "Đọc", "prepare": "Chuẩn bị", "reuse": "Tái dùng\nSilver",
    "filter_extract": "Lọc và\ntrích xuất", "features": "Tạo đặc\ntrưng",
    "dedup": "Quyết định\ntrùng", "matching": "Ghép vụ", "reconcile": "Đối soát",
    "writes": "Ghi", "commit_publish_other": "Công bố\nvà khác",
}
COLORS = {"B0": "#294f7f", "B1": "#007d71", "B2": "#af4e0b", "B3": "#775098"}


def load_runs(folder):
    runs = {}
    for path in sorted((folder / "raw").glob("B*.json")):
        r = json.loads(path.read_bytes())
        key = (r["workload"], r["engine"], r["run"])
        if key[0] not in LOADS or key[1] not in ENGINES or key[2] not in (1, 2) or key in runs:
            raise ValueError(f"Unexpected or duplicate result {path}")
        runs[key] = r
    if not runs:
        raise ValueError(f"No v2 results in {folder / 'raw'}")
    return runs


def classify(r, ref):
    state = status(r, ref)
    if state == "failed":
        msg = str(r.get("error", "")).lower()
        if r.get("oom") or any(x in msg for x in ("cgroup oom", "out of memory", "outofmemory", "memoryerror")):
            return "oom"
        if r.get("timeout") or "timeout" in msg or "timed out" in msg:
            return "timeout"
        if "exit 137" in msg:
            return "exit_137"
    if state != "ok":
        return state
    # Reject unsplit v1 timings and partial runs, even with a matching output.
    stages = r.get("stages") or {}
    if (r.get("config") != "v2" or not r.get("seconds") or not r.get("throughput") or r.get("startup_s") is None
            or not (r.get("rows") or {}).get("content_dedup")
            or any(stages.get(k) is None for k in STAGES)
            or not isclose(sum(stages[k] for k in STAGES), r["seconds"], abs_tol=.001)):
        return "incomplete"
    if r["rows"]["content_dedup"] != ref["rows"]["content_dedup"] or r.get("new_keys") != ref.get("new_keys"):
        return "different_volume"
    return "ok"


def measures(r):
    if not r:
        return {}
    values = metrics(r)
    if r.get("wall_s") is not None:
        values["wall_s"] = r["wall_s"]
    for k, v in (r.get("partial") or {}).items():
        if isinstance(v, dict):
            values.update({f"partial.{k}.{name}": val for name, val in v.items()})
        else:
            values[f"partial.{k}"] = v
    if r.get("ok") and r.get("seconds") and "stages.features" in values:
        values["feature_pct"] = 100 * values["stages.features"] / r["seconds"]
        values["other_pct"] = 100 - values["feature_pct"]
    return values


def fmt(v, digits=2):
    return "—" if v is None else f"{v:.{digits}f}".replace(".", ",")


def summarize(folder):
    runs = load_runs(folder)
    averages, eligible = {}, {}
    doc = [
        "# Tính tương đương của Batch A2 · phiên bản 2", "",
        "Mỗi lượt được kiểm tra sau khi đóng Journal, Silver và Canonical Gold. Hai lượt B0 phải "
        "có cùng SHA-256 trạng thái đầu vào và cùng kết quả đã chuẩn hóa. Các công nghệ còn lại "
        "phải khớp cả hai, gồm checkpoint, nhãn lọc, trích xuất, liên kết trùng, thành viên từng "
        "sự kiện, bài chờ duyệt, thương vong và bằng chứng ghép vụ. Khóa sự kiện được thay bằng "
        "danh sách khóa bài đã sắp xếp. Đây là kiểm tra tính nhất quán với B0.", "",
        "Bảng dưới giữ từng lượt đã hoàn thành dù lượt cùng cặp thất bại. CSV còn giữ số đo "
        "dở dang từ JSON của lượt lỗi. Chỉ tính trung bình, chênh lệch tuyệt đối và vẽ biểu đồ "
        "khi có hai lượt đạt. Ô trống hoặc dấu — biểu thị thiếu dữ liệu.", "",
    ]
    with (folder / "summary.csv").open("w", encoding="utf8", newline="") as out:
        writer = csv.writer(out, lineterminator="\n")
        writer.writerow(["workload", "engine", "eligible", "status_1", "status_2",
                         "metric", "run_1", "run_2", "mean", "abs_diff"])
        for load, title in LOADS.items():
            ref = runs.get((load, "B0", 1))
            if any(classify(runs.get((load, "B0", i)), ref) != "ok" for i in (1, 2)):
                ref = None
            doc.extend([f"## {title}", ""])
            if ref:
                audit = ref["audit"]
                counts = audit["counts"]
                doc.extend([
                    f"- SHA-256 trạng thái sau Streaming `{ref['snapshot']}`",
                    f"- SHA-256 đầu ra chuẩn `{audit['sha256']}`",
                    f"- B0 có {counts['silver_rows']} bài Silver, {counts['gold_articles']} bài Gold, "
                    f"{counts['assigned']} bài thuộc {counts['events']} vụ, "
                    f"{counts['pending_reviews']} bài chờ duyệt.", "",
                    "| Dữ liệu B0 | Số dòng | SHA-256 |", "|---|---:|---|",
                ])
                for key, d in sorted(audit["digests"].items()):
                    doc.append(f"| {key} | {d['rows']} | `{d['sha256']}` |")
            else:
                doc.append("Chưa có hai lượt B0 nhất quán để đối chiếu tải này.")
            doc.extend(["", "| Lượt | Trạng thái | Dòng khử trùng | Batch (s) | Bài mới/s | Đỉnh GiB | SHA-256 đầu ra (12 ký tự đầu) |",
                        "|---|---|---:|---:|---:|---:|---|"])
            for engine in ENGINES:
                pair = [runs.get((load, engine, i)) for i in (1, 2)]
                states = [classify(r, ref) for r in pair]
                valid = eligible[load, engine] = states == ["ok", "ok"]
                m1, m2 = map(measures, pair)
                for i, (r, vals, state) in enumerate(zip(pair, (m1, m2), states), 1):
                    peak = vals.get("resources.peak_bytes", vals.get("partial.peak_bytes"))
                    secs = fmt(vals.get("seconds")) if r and r.get("ok") else "—"
                    short = ((r or {}).get("audit") or {}).get("sha256", "—")[:12]
                    doc.append(f"| {engine} · {i} | {state} | {vals.get('rows.content_dedup', '—')} "
                               f"| {secs} | {fmt(vals.get('throughput'))} | "
                               f"{fmt(peak / 2**30 if peak is not None else None)} | `{short}` |")
                for name in sorted({"seconds", "throughput"} | m1.keys() | m2.keys()):
                    x, y = m1.get(name), m2.get(name)
                    avg = diff = None
                    if valid and None not in (x, y):
                        avg, diff = mean([x, y]), abs(x - y)
                        averages[load, engine, name] = avg
                    writer.writerow([load, engine, valid, *states, name, x, y, avg, diff])
            doc.append("")
    doc.extend(["## Các cặp đủ điều kiện so sánh", "",
                "| Cấu hình | " + " | ".join(LOADS.values()) + " | Đạt cả bốn |",
                "|---|" + "---|" * (len(LOADS) + 1)])
    for engine in ENGINES:
        passed = [eligible[load, engine] for load in LOADS]
        doc.append(f"| {engine} | " + " | ".join("Có" if x else "Không" for x in [*passed, all(passed)]) + " |")
    doc.extend(["", "Mã `ok` là khớp B0. `missing` là chưa có lượt, `failed` là lỗi thực thi, "
                "`timeout` là quá thời gian, `oom` là có bằng chứng lỗi bộ nhớ. "
                "`exit_137` chỉ ghi nhận tiến trình bị dừng, chưa đủ để quy cho thiếu RAM. "
                "`invalid` là kiểm tra nội bộ thất bại, `incomplete` là số đo chưa đầy đủ, "
                "`no_baseline` là chưa có mốc. `different_input`, `different_output` và "
                "`different_volume` lần lượt chỉ khác trạng thái, kết quả và khối lượng.", ""])
    (folder / "correctness.md").write_text("\n".join(doc), encoding="utf8")
    return averages


def charts(folder, averages):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.colors import PowerNorm
    from matplotlib.patches import Patch
    from matplotlib.ticker import MaxNLocator

    def figure(title, note, height=6, width=12, panels=1):
        fig, axes = plt.subplots(1, panels, figsize=(width, height), squeeze=False)
        fig.subplots_adjust(left=.09, right=.96, top=1-1.2/height, bottom=1.12/height, wspace=.18)
        fig.text(.04, 1-.36/height, "A2    /    BATCH V2     •     TRUNG BÌNH HAI LƯỢT ĐẠT",
                 color="#00796e", fontsize=10, weight="bold")
        fig.text(.04, 1-.86/height, title, color=INK, fontsize=18, weight="bold")
        fig.text(.04, .28/height, note, color=MUTED, fontsize=10)
        for ax in axes[0]:
            ax.spines[:].set_visible(False)
            ax.tick_params(length=0, colors=MUTED, pad=7)
            ax.set_axisbelow(True)
            ax.grid(axis="y", color="#dde7eb")
            ax.yaxis.set_major_locator(MaxNLocator(nbins=6))
        return fig, axes[0]

    def save(fig, name):
        fig.savefig(folder / f"{name}.png", dpi=145, facecolor="white")
        plt.close(fig)

    def legend(fig, engines):
        fig.legend(handles=[Patch(color=COLORS[e], label=e) for e in engines],
                   loc="upper right", bbox_to_anchor=(.97, .985), ncol=4, frameon=False)

    def value(load, eng, key):
        if key == "speedup":
            seconds = averages.get((load, eng, "seconds"))
            return averages[load, "B0", "seconds"] / seconds if seconds else None
        return averages.get((load, eng, key))

    # No extrapolation. A failed pair has no data point, not a zero-second run.
    counts = {load: value(load, "B0", "rows.content_dedup") for load in LOADS}
    ordered = sorted(LOADS, key=lambda load: counts[load] or float("inf"))
    fig, (ax,) = figure("Thời gian Batch theo số dòng thực sự vào khử trùng",
                       "Trục ngang là số dòng đầu vào khử trùng. Trục dọc là giây xử lý, chưa gồm khởi động. Chỉ vẽ cặp đạt.")
    legend(fig, ENGINES)
    for engine, marker in zip(ENGINES, ("o", "s", "^", "D")):
        points = [(counts[load], value(load, engine, "seconds")) for load in ordered
                  if value(load, engine, "seconds") is not None]
        if points:
            x, y = zip(*points)
            ax.scatter(x, y, color=COLORS[engine], s=72, alpha=.85, marker=marker, edgecolors="white")
    positions = [int(counts[load]) for load in ordered if counts[load]]
    ax.set_xticks(positions, [f"{n:,}".replace(",", ".") for n in positions], rotation=20)
    if not positions:
        ax.text(.5, .5, "Chưa đủ hai lượt B0 nhất quán", transform=ax.transAxes, ha="center", color=MUTED)
    ax.grid(axis="x", color="#dde7eb", ls="--")
    ax.set_ylabel("Giây", color=INK)
    ax.margins(x=.08, y=.12)
    ax.set_ylim(bottom=0)
    save(fig, "scale")

    def grouped(filename, title, note, panels, engines=ENGINES):
        fig, axes = figure(title, note, width=14 if len(panels) > 1 else 12, panels=len(panels))
        legend(fig, engines)
        for ax, (field, divisor, caption) in zip(axes, panels):
            max_value = 0
            width = .82 / len(engines)
            for i, load in enumerate(ordered):
                for j, eng in enumerate(engines):
                    x = i + (j - (len(engines)-1)/2) * width
                    v = value(load, eng, field)
                    if v is not None:
                        v /= divisor
                        max_value = max(max_value, v)
                        ax.bar(x, v, width=width*.9, color=COLORS[eng])
                    ax.annotate(fmt(v), (x, v or 0), xytext=(0, 11 if field == "speedup" else 4), textcoords="offset points",
                                color=INK, fontsize=8.5, ha="center",
                                rotation=90 if len(panels) > 1 else 0)
            if field == "speedup":
                ax.axhline(1, lw=1.2, color=INK, ls="--")
                max_value = max(max_value, 1)
            if caption:
                ax.set_title(caption, color=INK, weight="bold", fontsize=10)
            ticks = [LOADS[k] + "\n" + (f"{int(counts[k]):,}".replace(",", ".") if counts[k] else "—")
                     for k in ordered]
            ax.set_xticks(range(len(ordered)), ticks, color=INK, fontsize=9)
            ax.set_xlim(-.5, len(ordered)-.5)
            ax.set_ylim(0, max_value * (1.24 if len(panels) > 1 else 1.14) or 1)
        save(fig, filename)

    grouped("throughput", "Số bài mới hoàn tất mỗi giây",
            "Dưới mỗi tên tải là số dòng khử trùng. Tốc độ dùng số khóa bài mới hoặc thay đổi đã hoàn tất. Dấu — là thiếu cặp đạt.",
            [("throughput", 1, "")])
    grouped("ram", "Bộ nhớ đỉnh của toàn bộ tiến trình xử lý (GiB)",
            "Dưới mỗi tên tải là số dòng khử trùng. Mỗi cột là trung bình hai giá trị đỉnh. Dấu — là thiếu cặp đạt.",
            [("resources.peak_bytes", 2**30, "")])
    grouped("speedup", "Tỷ số thời gian Batch của B0 so với từng cấu hình",
            "Tỷ số hai thời gian trung bình trên 1 nghĩa là nhanh hơn B0. Dưới tên tải là số dòng khử trùng. Dấu — là thiếu cặp đạt.",
            [("speedup", 1, "")], ENGINES[1:])
    grouped("dispatch", "Khởi động và tạo đặc trưng khử trùng",
            "B0 tạo đặc trưng trong tiến trình chính. B1–B3 gồm cả tính toán, truyền dữ liệu và điều phối. Dấu — là thiếu cặp đạt.",
            [("startup_s", 1, "Khởi động (giây)"), ("stages.features", 1, "Tạo đặc trưng (giây)")])

    pairs = [(load, e) for load in ordered for e in ENGINES]
    labels = [f"{LOADS[load]}   {e}" for load, e in pairs]
    fig, (ax,) = figure("Thời gian từng công đoạn (giây)",
                       "Bước tạo đặc trưng gồm cả điều phối. Cột cuối gồm commit, công bố và chi phí còn lại. Dấu — là thiếu cặp đạt.",
                       height=8, width=14)
    fig.subplots_adjust(left=.15)
    matrix = [[averages.get((load, e, "stages." + key), float("nan")) for key in STAGES] for load, e in pairs]
    peak = max((n for row in matrix for n in row if isfinite(n)), default=1)
    norm = PowerNorm(gamma=.5, vmin=0, vmax=peak or 1)
    ax.grid(False)
    ax.imshow(matrix, cmap="GnBu", aspect="auto", norm=norm)
    ax.set_yticks(range(len(pairs)), labels)
    ax.set_xticks(range(len(STAGES)), list(STAGES.values()))
    for i, row in enumerate(matrix):
        if i and i % 4 == 0:
            ax.axhline(i-.5, lw=3, color="white")
        for j, n in enumerate(row):
            text = "—" if not isfinite(n) else "<0,01" if 0 < n < .01 else fmt(n)
            ax.text(j, i, text, ha="center", va="center", fontsize=9,
                    color="white" if isfinite(n) and norm(n) > .7 else INK)
    save(fig, "stages")

    fig, (ax,) = figure("Tỷ trọng thời gian của phần tạo đặc trưng và phần còn lại",
                       "B1–B3 giao tạo đặc trưng cho worker. Phần chung có cả bước tuần tự và thư viện đa luồng. Dấu — là thiếu cặp đạt.",
                       height=8)
    fig.subplots_adjust(left=.17)
    common, single, dispatched = "#dce6ed", "#526b7a", "#007d71"
    ax.grid(False)
    for i, (load, engine) in enumerate(pairs):
        pct = value(load, engine, "feature_pct")
        if pct is None:
            ax.text(1, i, "—", va="center", color=MUTED)
            continue
        ax.barh(i, 100, color=common, height=.72)
        ax.barh(i, pct, color=single if engine == "B0" else dispatched, height=.72)
        ax.text(pct-1 if pct > 11 else pct+1, i, fmt(pct, 1) + " %", va="center",
                ha="right" if pct > 11 else "left", color="white" if pct > 11 else INK, fontsize=9)
    ax.set_yticks(range(len(pairs)), labels)
    ax.set_xlim(0, 100)
    ax.set_ylim(len(pairs)-.5, -.5)
    fig.legend(handles=[Patch(color=single, label="B0 tại chỗ"), Patch(color=dispatched, label="B1–B3 qua worker"),
                        Patch(color=common, label="Phần chung")], loc="upper right", bbox_to_anchor=(.97,.985),
               ncol=3, frameon=False)
    save(fig, "share")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--folder", type=Path, default=DEST)
    folder = parser.parse_args().folder
    charts(folder, summarize(folder))
