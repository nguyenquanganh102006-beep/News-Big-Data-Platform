"""Plot the arithmetic means of the two Phase 1 observations, without running adapters."""
import argparse
import json
from pathlib import Path
from statistics import fmean

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter, LogLocator, MaxNLocator, NullLocator


ROOT = Path(__file__).resolve().parents[1] / "docs/benchmark/phase_1"
INK, MUTED = "#132F48", "#496478"
TEAL, BLUE, ORANGE, PURPLE = "#007D71", "#2666A4", "#AD5613", "#70549C"


def two_runs(root, case):
    pair = []
    for index in (1, 2):
        path = root / "raw" / f"{case}-{index}.json"
        row = json.loads(path.read_bytes())
        if row["case"] != case or row["run"] != index or not row["integrity"]:
            raise ValueError(f"Invalid observation in {path}")
        pair.append(row)
    return pair


def label(value, digits):
    return f"{value:,.{digits}f}".translate(str.maketrans(",.", ".,"))


def chart(root, name, title, note, cases, panels, foot, *, log=False):
    pairs = [two_runs(root, key) for key in cases]
    fig, axes = plt.subplots(1, len(panels), figsize=(12, 6.75), sharey=True)
    fig.subplots_adjust(top=.73, bottom=.205, left=.19, right=.97, wspace=.22)
    fig.text(.04, .935, "A2    /    PHASE 1     •     TRUNG BÌNH HAI LƯỢT", color=TEAL,
             size=10, weight="bold")
    fig.text(.04, .854, title, color=INK, size=22, weight="bold")
    fig.text(.04, .802, note, color=MUTED, size=12)
    fig.text(.04, .060, foot, color=MUTED, size=10.5)
    for ax, (field, caption, color, digits) in zip(axes, panels):
        scale = 1e6 if field.endswith("_bytes") else 1
        values = [fmean(row[field] for row in pair) / scale for pair in pairs]
        ax.set_title(caption, fontsize=11.5, color=INK, weight="bold", pad=11)
        ax.set_axisbelow(True)
        ax.grid(axis="x", color="#DCE6ED", linewidth=.8)
        ax.spines[:].set_visible(False)
        ax.tick_params(axis="both", length=0, pad=7, labelsize=9, colors=MUTED)
        ax.set_yticks(range(len(cases)), labels=list(cases.values()), fontsize=11,
                      color=INK, fontweight="bold")
        ax.set_ylim(len(cases) - .5, -.5)
        if log:
            ax.set_xscale("log")
            ax.set_xlim(min(values) / 1.5, max(values) * (max(values)/min(values)*2)**.42)
            ax.xaxis.set_major_locator(LogLocator(base=10))
            ax.xaxis.set_minor_locator(NullLocator())
        else:
            ax.set_xlim(0, max(values) * 1.47)
            ax.xaxis.set_major_locator(MaxNLocator(nbins=3))
        ax.xaxis.set_major_formatter(FuncFormatter(lambda x, _: f"{x:g}".replace(".", ",")))
        for i, value in enumerate(values):
            if log:
                ax.scatter(value, i, color=color, s=75)
            else:
                ax.barh(i, value, height=.42, color=color)
            ax.annotate(label(value, digits), (value, i), xytext=(9 if log else 5, 0),
                        textcoords="offset points", va="center", color=INK,
                        fontsize=10, weight="bold")
    fig.savefig(root / f"{name}.png", dpi=160, facecolor="white")
    plt.close(fig)


def main(root):
    chart(root, "filesystems", "Tốc độ và dung lượng theo hệ thống tệp",
          "Parquet Snappy, gộp theo đợt  •  HDFS chạy trong Docker trên cùng máy với client",
          {"local": "Local", "hdfs-1-rf1": "1 DataNode · RF1",
           "hdfs-3-rf1": "3 DataNode · RF1", "hdfs-3-rf2": "3 DataNode · RF2",
           "hdfs-3-rf3": "3 DataNode · RF3"},
          [("append_MB_s", "Ghi thêm (MB/s)", TEAL, 2),
           ("full_MB_s", "Đọc hết (MB/s)", BLUE, 2),
           ("logical_bytes", "Logic (MB)", PURPLE, 2),
           ("allocated_bytes", "Đã cấp (MB)", ORANGE, 2)],
          "RF là số bản sao. Dung lượng HDFS tính theo spaceConsumed, gồm bản sao và chưa tính chi phí Docker.")
    chart(root, "layouts", "Số tệp và thời gian đọc cửa sổ ghép sự kiện",
          "Parquet Snappy trên ổ cục bộ  •  Các trục ngang dùng thang logarit và có giới hạn riêng",
          {"small": "Tệp nhỏ", "local": "Gộp theo đợt", "day": "Theo ngày", "hour": "Theo ngày và giờ"},
          [("files", "Tổng số tệp", PURPLE, 0),
           ("stream_s", "Đọc 4 giờ (giây)", TEAL, 3),
           ("batch_s", "Đọc 72 giờ (giây)", BLUE, 3)],
          "Mỗi chấm là trung bình hai lượt. Thời gian đọc gồm chọn tệp, giải mã và lọc theo thời điểm đăng.",
          log=True)
    chart(root, "formats", "Dung lượng và thời gian theo định dạng",
          "Ổ cục bộ  •  Gộp theo đợt  •  Cùng schema và thứ tự bản ghi ở cả ba định dạng",
          {"jsonl": "JSONL\nkhông nén", "local": "Parquet\nSnappy", "orc": "ORC\nSnappy"},
          [("logical_bytes", "Dung lượng (MB)", PURPLE, 2),
           ("append_s", "Ghi thêm (giây)", TEAL, 3),
           ("full_s", "Đọc hết (giây)", BLUE, 3)],
          "Thời gian ghi gồm mã hóa và ghi bền. So sánh JSONL với hai định dạng cột bao gồm cả tác động của nén.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results", type=Path, default=ROOT, help="Directory containing raw/")
    main(parser.parse_args().results)
