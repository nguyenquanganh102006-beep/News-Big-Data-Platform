"""Summarize the two locked Phase 1 confirmation runs without contacting HDFS."""
import argparse
import csv
import json
from math import isfinite
from pathlib import Path
from statistics import mean


ROOT = Path(__file__).resolve().parents[1] / "docs/benchmark/phase_1_final"
LAYERS = {"bronze": "Bronze", "stream": "Silver Streaming", "batch": "Silver Batch"}
INK, MUTED = "#132F48", "#496478"
TEAL, BLUE, ORANGE, PURPLE = "#007D71", "#2666A4", "#AD5613", "#70549C"


def flatten(record, prefix=()):
    for name, value in record.items():
        path = prefix + (name,)
        if isinstance(value, dict):
            yield from flatten(value, path)
        elif type(value) in (int, float):
            if not isfinite(value):
                raise ValueError(f"Non-finite metric {path}")
            yield path, value


def summarize(folder):
    runs = []
    for i in (1, 2):
        row = json.loads((folder / f"run{i}.json").read_bytes())
        if row.get("run") != i or row.get("status") != "ok":
            raise ValueError(f"Invalid run {i}")
        runs.append(dict(flatten(row)))
    averages = {}
    with (folder / "summary.csv").open("w", encoding="utf8", newline="") as stream:
        writer = csv.writer(stream, lineterminator="\n")
        writer.writerow(["layer", "stage", "metric", "run_1", "run_2", "mean", "abs_diff"])
        for path in sorted(runs[0].keys() | runs[1].keys()):
            if path == ("run",) or path[-1] in {"block_id", "port", "articles_per_s", "initial_bytes", "final_bytes", "delta_bytes"}:
                continue
            if path[0] == "layers":
                layer, stage = path[1], ".".join(path[2:-1]) or "overall"
            else:
                layer, stage = "experiment", ".".join(path[:-1]) or "overall"
            a, b = [r.get(path) for r in runs]
            delta = None
            if a is not None and b is not None:
                averages[path] = mean((a, b))
                delta = abs(a - b)
            writer.writerow([layer, stage, path[-1], a, b, averages.get(path), delta])
    return averages


def label(number, digits):
    return f"{number:,.{digits}f}".translate(str.maketrans(",.", ".,"))


def charts(folder, averages):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.ticker import MaxNLocator

    def chart(name, title, labels, panels, footer):
        fig, axes = plt.subplots(1, len(panels), figsize=(12, 6.75), sharey=True)
        fig.subplots_adjust(left=.22, right=.98, top=.71, bottom=.245, wspace=.2)
        fig.text(.045, .925, "A2    /    PHASE 1     •     XÁC NHẬN CẤU HÌNH", color=TEAL,
                 fontsize=10, weight="bold")
        fig.text(.045, .84, title, color=INK, fontsize=21, weight="bold")
        fig.text(.045, .782, "HDFS   •   3 DataNode   •   RF2   •   ORC Snappy   •   Trung bình hai lượt",
                 color=MUTED, fontsize=12)
        fig.text(.045, .065, footer, color=MUTED, fontsize=10.5, linespacing=1.6)
        for ax, (caption, values, color, digits) in zip(axes, panels):
            ax.set_title(caption, color=INK, fontsize=11, weight="bold", pad=12)
            ax.set_axisbelow(True)
            ax.grid(axis="x", color="#DCE6ED", linewidth=.8)
            ax.spines[:].set_visible(False)
            ax.tick_params(length=0, pad=6, colors=MUTED, labelsize=9)
            ax.set_yticks(range(len(labels)), labels=labels, color=INK, fontsize=10, weight="bold")
            ax.set_ylim(len(labels) - .5, -.5)
            ax.set_xlim(0, max(values) * 1.65 or 1)
            ax.xaxis.set_major_locator(MaxNLocator(nbins=3, integer=digits == 0))
            ax.xaxis.set_major_formatter(lambda x, _: f"{x:g}".replace(".", ","))
            ax.barh(range(len(labels)), values, color=color, height=.42)
            for i, value in enumerate(values):
                ax.annotate(label(value, digits), (value, i), xytext=(5, 0),
                            textcoords="offset points", va="center", fontsize=9.5,
                            weight="bold", color=INK)
        fig.savefig(folder / f"{name}.png", dpi=160, facecolor="white")
        plt.close(fig)

    def layer_values(*fields, scale=1):
        return [averages[("layers", layer, *fields)] / scale for layer in LAYERS]

    def compact(field, digits=0, scale=1):
        return label(averages["layers", "bronze", "compaction", field] / scale, digits)

    chart("storage", "Ghi dữ liệu và dung lượng từng tầng", list(LAYERS.values()), [
        ("Lịch sử (dòng/s)", layer_values("history", "rows_s"), TEAL, 0),
        ("Ghi thêm (dòng/s)", layer_values("append", "rows_s"), BLUE, 0),
        ("Logic (MB)", layer_values("logical_bytes", scale=1e6), PURPLE, 2),
        ("Gồm bản sao (MB)", layer_values("physical_bytes", scale=1e6), ORANGE, 2),
    ], f"Gộp Bronze theo ngày UTC từ {compact('before_files')} còn {compact('after_files')} tệp "
       f"trong {compact('seconds', 3)} giây.\n"
       f"Lượng dữ liệu khi gộp gồm {compact('read_bytes', 2, 1e6)} MB đọc và "
       f"{compact('write_bytes', 2, 1e6)} MB ghi. Một MB bằng 10⁶ byte.")

    scans = [(layer, "full") for layer in LAYERS] + [("stream", "window"), ("batch", "window")]

    def read_values(field, scale=1):
        return [averages["layers", layer, stage, field] / scale for layer, stage in scans]

    chart("reads", "Khối lượng quét và thời gian đọc", [
        "Bronze · toàn bộ", "Streaming · toàn bộ", "Batch · toàn bộ",
        "Streaming · 4 giờ", "Batch · 72 giờ",
    ], [
        ("Thời gian (giây)", read_values("seconds"), TEAL, 3),
        ("Tệp đã quét", read_values("files"), BLUE, 0),
        ("Đã quét (MB)", read_values("bytes", 1e6), PURPLE, 2),
        ("Dòng trả về", read_values("rows"), ORANGE, 0),
    ], "Silver Streaming được chia theo ngày và giờ UTC. Silver Batch được chia theo ngày UTC.\n"
       "Mỗi hàng là một thao tác đọc độc lập. Dòng trả về được đếm sau khi lọc theo thời điểm đăng.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--folder", type=Path, default=ROOT)
    root = parser.parse_args().folder
    charts(root, summarize(root))
