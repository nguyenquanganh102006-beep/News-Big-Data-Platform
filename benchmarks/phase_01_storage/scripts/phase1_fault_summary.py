"""Summarize one-DataNode fault trials without starting Docker or running workloads."""
import argparse
import csv
import json
import math
from pathlib import Path
from statistics import median, stdev


ROOT = Path(__file__).resolve().parents[1] / "docs/benchmark/phase_1_fault"
COLORS = {1: "#AD5613", 2: "#2666A4", 3: "#007D71"}
INK, MUTED = "#132F48", "#496478"
ACCESS = [
    ("no_retry_pct", "Không thử lại"),
    ("retry_pct", "Có thử lại"),
    ("confirmed_pct", "Sau xác nhận"),
    ("no_retry_first_pct", "Không thử lại"),
    ("retry_first_pct", "Lần gọi đầu"),
    ("retry_final_pct", "Sau thử lại"),
]
RECOVERY = [
    ("detection_s", "Phát hiện lỗi"),
    ("registration_s", "Đăng ký lại"),
    ("recovery_s", "Đọc lại đủ"),
    ("replication_s", "Đủ bản sao"),
]


def load(folder):
    trials = {rf: {} for rf in COLORS}
    for path in sorted((folder / "raw").glob("*.json")):
        record = json.loads(path.read_bytes())
        rf, run = record["rf"], record["run"]
        if rf not in trials or run in trials[rf]:
            raise ValueError(f"Unexpected RF or duplicate run in {path}")
        trials[rf][run] = {**record["metrics"], "trial_valid": record["valid"]}
    for rf, runs in trials.items():
        if len(runs) != 2:
            raise ValueError(f"Expected two trials for RF{rf}, found {len(runs)}")
    return trials


def summarize(trials, folder):
    rows = [r for runs in trials.values() for r in runs.values()]
    keys = sorted(set().union(*(row.keys() for row in rows)))
    required = {k for k, _ in ACCESS + RECOVERY} | {"outage_lower_s", "outage_upper_s"}
    if required.difference(keys):
        raise ValueError(f"Missing fields: {sorted(required.difference(keys))}")
    with (folder / "summary.csv").open("w", newline="", encoding="utf8") as stream:
        writer = csv.writer(stream, lineterminator="\n")
        writer.writerow(["rf", "metric", "n_total", "n_observed", "n_missing",
                         "median", "min", "max", "stdev"])
        for key in keys:
            observed = [r[key] for r in rows if r.get(key) is not None]
            if observed and all(not isinstance(x, (float, int)) for x in observed) and key not in required:
                continue
            if any(not isinstance(x, (float, int)) or not math.isfinite(x) for x in observed):
                raise ValueError(f"Non-numeric or non-finite observation: {key}")
            for rf, runs in trials.items():
                values = [r[key] for r in runs.values() if r.get(key) is not None]
                stats = [fn(values) if values else None for fn in (median, min, max)]
                writer.writerow([rf, key, len(runs), len(values), len(runs) - len(values),
                                 *stats, stdev(values) if len(values) >= 2 else None])


def label(x):
    return f"{x:.2f}".replace(".", ",")


def figure(plt, title, note, foot):
    fig = plt.figure(figsize=(12, 6.75))
    fig.text(.05, .93, "A2    /    PHASE 1     •     DỪNG MỘT TRONG BA DATANODE",
             fontsize=11, weight="bold", color=COLORS[3])
    fig.text(.05, .845, title, fontsize=22, weight="bold", color=INK)
    fig.text(.05, .79, note, fontsize=12, color=MUTED)
    fig.text(.05, .055, foot, fontsize=10.5, color=MUTED)
    return fig


def style(ax):
    ax.set_axisbelow(True)
    ax.grid(axis="x", color="#DCE6ED", linewidth=.8)
    ax.spines[:].set_visible(False)
    ax.tick_params(length=0, pad=7, labelsize=10, colors=MUTED)
    ax.xaxis.set_major_formatter(lambda x, _: f"{x:g}".replace(".", ","))


def panel(ax, trials, field, title, limit):
    style(ax)
    ax.set_title(title, fontsize=12, color=INK, weight="bold", pad=10)
    ax.set_yticks(list(COLORS), labels=["RF1", "RF2", "RF3"])
    ax.set_ylim(3.55, .45)
    ax.set_xlim(0, limit * 1.5)
    ax.set_xticks([0, limit / 2, limit])
    for rf, runs in trials.items():
        values = [r[field] for r in runs.values() if r.get(field) is not None]
        if not values:
            ax.text(0, rf, "Thiếu số đo", va="center", color=MUTED, fontsize=10)
            continue
        center = median(values)
        ax.barh(rf, center, height=.38, color=COLORS[rf])
        ax.plot([min(values), max(values)], [rf, rf], "|-", color=INK, lw=1.5, markersize=8)
        text = label(center) + ("*" if len(values) < len(runs) else "")
        ax.annotate(text, (max(values), rf), xytext=(7, 0), textcoords="offset points",
                    va="center", fontsize=10, color=INK, weight="bold")


def charts(folder, trials):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    def save(fig, name):
        fig.savefig(folder / (name + ".png"), dpi=160, facecolor="white")
        plt.close(fig)

    note = "Thanh biểu thị trung vị, đoạn đen nối hai giá trị đo. Dấu * chỉ có một giá trị quan sát được."
    fig = figure(plt, "Khả năng đọc khi một DataNode dừng",
                 "Hàng trên tính theo % dòng đọc được, hàng dưới tính theo % yêu cầu thành công.", note)
    axes = fig.subplots(2, 3)
    fig.subplots_adjust(left=.09, right=.98, top=.665, bottom=.16, wspace=.31, hspace=.85)
    fig.text(.05, .72, "DÒNG DỮ LIỆU", color=MUTED, fontsize=10, weight="bold")
    fig.text(.05, .39, "YÊU CẦU ĐỌC", color=MUTED, fontsize=10, weight="bold")
    for ax, (field, title) in zip(axes.flat, ACCESS):
        panel(ax, trials, field, title, 100)
    save(fig, "access")

    fig = figure(plt, "Phát hiện lỗi và khôi phục HDFS",
                 "Đơn vị giây. Phát hiện tính từ khi dừng node. Ba mốc còn lại tính từ khi khởi động lại.", note)
    axes = fig.subplots(2, 2)
    fig.subplots_adjust(left=.09, right=.98, top=.68, bottom=.16, wspace=.2, hspace=.8)
    maximum = max((r.get(field) or 0 for group in trials.values()
                   for r in group.values() for field, _ in RECOVERY), default=0)
    limit = max(1, math.ceil(maximum))
    for ax, (field, title) in zip(axes.flat, RECOVERY):
        panel(ax, trials, field, title, limit)
    save(fig, "recovery")

    fig = figure(plt, "Cận thời gian gián đoạn truy cập",
                 "Mốc 0 là khi dừng node. Đối chiếu phép thử một byte mỗi tệp và các lần đọc đủ dữ liệu.",
                 "Đoạn màu nối hai cận. Cận dưới 0 không chứng minh có gián đoạn. Dấu ≥ chỉ trường hợp thiếu cận trên.")
    ax = fig.add_axes([.16, .19, .81, .55])
    style(ax)
    ticks = []
    maximum = 0
    for rf, runs in trials.items():
        for run, r in sorted(runs.items()):
            y = len(ticks)
            ticks.append(f"RF{rf}   ·   Lượt {run}")
            lo, hi = r.get("outage_lower_s"), r.get("outage_upper_s")
            if lo is None and hi is None:
                ax.text(0, y, "Không đủ dữ liệu", va="center", color=MUTED)
                continue
            if lo is None or hi is None:
                endpoint = hi if lo is None else lo
                text = ("≤ " if lo is None else "≥ ") + label(endpoint)
                ax.scatter(endpoint, y, color=COLORS[rf], marker="<" if lo is None else ">", s=90)
            else:
                if hi < lo:
                    raise ValueError(f"Invalid outage interval for RF{rf} run {run}")
                endpoint = hi
                text = label(lo) if lo == hi else f"{label(lo)} – {label(hi)}"
                ax.plot([lo, hi], [y, y], "o-", color=COLORS[rf], lw=4, markersize=7)
            maximum = max(maximum, endpoint)
            ax.annotate(text, (endpoint, y), xytext=(10, 0), textcoords="offset points",
                        va="center", color=INK, weight="bold")
    ax.set_ylim(len(ticks) - .45, -.55)
    ax.set_yticks(range(len(ticks)), labels=ticks)
    ax.set_xlim(-.02 * max(1, maximum), max(1, maximum) * 1.3)
    ax.set_xlabel("Giây kể từ khi dừng DataNode", color=MUTED)
    save(fig, "interruption")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--folder", type=Path, default=ROOT, help="Trial directory containing raw/")
    folder = parser.parse_args().folder
    trials = load(folder)
    summarize(trials, folder)
    charts(folder, trials)
