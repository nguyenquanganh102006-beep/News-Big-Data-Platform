"""Offline V2 reports. Never start a workload or overwrite a frozen choice."""
import argparse
from collections import defaultdict
import json
from pathlib import Path
import shutil
from statistics import mean, median

from phase3.analysis import COLORS, INK, describe, messages, number, percentile, values, write_csv
from phase3.v2.plans import ENGINES, GRIDS, HERE, config, suite

MODES = ("pilot", "edges", "recovery", "bridge", "official")
PREFERENCE = ("lag_at_stop", "latency_p95", "cpu_per_article", "ram_peak")
WEIGHTS = {"current": (30, 25, 20, 10, 10, 5, 0), "heavy": (10, 15, 15, 15, 15, 30, 0),
           "efficient": (15, 30, 15, 5, 5, 5, 25)}
# Five 5-point penalties in the 25-point operations criterion. Each listed
# dependency costs 20% of that criterion, not 20% of the whole evaluation.
EXTRAS = {"S0": (), "S1": ("pool",), "S2": ("IPC", "changelog"),
          "S3": ("JVM", "checkpoint"), "S4": ("JVM", "IPC", "checkpoint", "pool")}


def fmt(x, precision=2):
    return f"{x:.{precision}f}".replace(".", ",") if number(x) else "—"


def valid(r):
    return (r.get("status") == "completed" and r.get("correctness_status") == "pass"
            and r.get("missing_count", 0) == 0 and r.get("duplicate_count", 0) == 0)


def load():
    rows = []
    for mode in MODES:
        for path in sorted((HERE / "results" / mode).glob("*.json")):
            r = json.loads(path.read_bytes())
            if not isinstance(r, dict) or r.get("engine") not in ENGINES or "status" not in r:
                continue
            r.update(mode=mode, filename=path.name, artifact_bytes=path.stat().st_size)
            rows.append(r)
    return rows


def select(rows, **where):
    return [r for r in rows if all(r.get(k) == v for k, v in where.items())]


def eligible(r):
    return (valid(r) and r["mode"] == "pilot" and r.get("resource_cpu") == 8
            and r.get("input_message_count") == 16 and r.get("offered_rate") == 5
            and all(number(r.get(key)) for key in PREFERENCE))


def freeze(rows, path):
    chosen = {}
    for engine in ENGINES:
        attempts = select(rows, mode="pilot", engine=engine)
        configs = [config(engine, i) for i in range(len(GRIDS[engine]))]
        if any(not any(r.get("config") == cfg for r in attempts) for cfg in configs):
            return {}
        passed = [r for r in attempts if eligible(r) and r.get("config") in configs]
        if not passed:
            return {}
        chosen[engine] = min(passed, key=lambda r: tuple(r[k] for k in PREFERENCE)
                             + (configs.index(r["config"]),))
    selected = {engine: r["config"] for engine, r in chosen.items()}
    if path.exists():
        if json.loads(path.read_bytes()) != selected:
            raise ValueError("Pilot selection no longer matches frozen.json. Review the run history.")
    else:
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps(selected, indent=2, ensure_ascii=False)+"\n", encoding="utf8")
        tmp.rename(path)
    return chosen


def summarize(rows, folder):
    raw, summary = [], []
    groups = defaultdict(list)
    for r in rows:
        row = {k: v for k, v in r.items() if not isinstance(v, (dict, list))}
        row["config"] = json.dumps(r.get("config"), sort_keys=True)
        raw.append(row)
        key = (r["mode"], r["engine"], r.get("scenario"), r.get("resource_cpu"), row["config"])
        groups[key].append(r)
    for (mode, engine, scenario, cpu, cfg), part in groups.items():
        passed = [r for r in part if valid(r)]
        header = dict(mode=mode, engine=engine, scenario=scenario, cpu=cpu, config=cfg,
                      attempts=len(part), passed=len(passed), failed=len(part)-len(passed))
        metrics = {k for r in passed for k, v in r.items() if number(v)} | {"output_throughput"}
        for field in sorted(metrics - {"repeat_id", "random_seed", "started_at", "finished_at"}):
            summary.append(dict(**header, scope="run", metric=field, **describe(values(passed, field))))
        for field in ("latency", "queue", "processing", "feature", "l1_lookup", "l1_decision",
                      "active_l1", "active_l2", "candidate", "candidates", "l2", "update", "write"):
            summary.append(dict(**header, scope="message", metric=field, **describe(messages(passed, field))))
    write_csv(folder / "runs.csv", raw)
    write_csv(folder / "summary.csv", summary)


def estimates(chosen, plans, folder):
    estimates = []
    for engine, r in chosen.items():
        # One service per attempt. Measured wall residual includes warm-up,
        # history restore, validation and any pilot teardown timed by runner.
        observed = r.get("duration") or (16 / r["overall_throughput"])
        fixed = max(0., r["total_seconds"] - observed)
        rate = 16 / observed
        for p in plans:
            n, history = p["count"], p["history"]
            family = p["benchmark_id"]
            repeats = 3 if family == "B0" else 2
            trace = sum(p.get("delays") or [])
            release = max(trace, p.get("duration") or 0, (n-1)/p["rate"] if n and p["rate"] else 0)
            restart = r["startup_time"] if p["fault"] in ("before", "after") else 0
            pause = 5 if p["fault"] in ("F5", "F6") else 0
            # 5 s / 5k history and 4 KiB/article are planning allowances.
            setup = fixed + history/1000 + restart + pause
            size = r["artifact_bytes"] * max(n, 16)/16
            staged = (r.get("state_bytes") or 0) + (r.get("checkpoint_bytes") or 0) + 4096 * (history+n)
            estimates.append(dict(engine=engine, benchmark=family, scenario=p["scenario"],
                                  repeats=repeats, articles=n*repeats, release_s=repeats*release,
                                  estimated_s=repeats*(setup+max(release, n/rate)),
                                  slow_s=repeats*(setup+max(release, 2*n/rate)),
                                  results_bytes=round(size*repeats), retained_bytes=round((size+staged)*repeats)))
    if sum(x["repeats"] for x in estimates) != 165:
        raise ValueError("Unexpected official run count")
    write_csv(folder / "estimates.csv", estimates)
    mins, slow, release, disk, count = [sum(x[key] for x in estimates)
                                        for key in ("estimated_s", "slow_s", "release_s", "retained_bytes", "articles")]
    free = shutil.disk_usage(folder).free / 2**30
    info = (f"165 lượt dự kiến phát {count:,} tin, cần khoảng {fmt(mins/3600)} giờ. "
            f"Khi tốc độ xử lý giảm một nửa, mô hình cho {fmt(slow/3600)} giờ. "
            f"Riêng lịch phát và chờ rỗi chiếm {fmt(release/3600)} giờ. "
            f"Dự trù {fmt(disk/2**30)} GiB cho kết quả và trạng thái nếu giữ mọi bản sao. "
            f"Ổ chứa báo cáo còn {fmt(free)} GiB tại lúc tổng hợp.")
    print(info)
    return [
        "## Ngân sách dự kiến", "", info, "",
        "Mỗi lượt gồm phần cố định đo từ thời gian tổng pilot trừ thời gian xử lý, cộng phần lớn hơn "
        "giữa lịch phát và số tin chia tốc độ hoàn tất pilot. Dự phòng 1 giây mỗi 1.000 bài lịch sử, "
        "một lần khởi động thêm khi tiến trình dừng, 5 giây khi mất kết nối. Tốc độ pilot bị giới hạn "
        "bởi lịch phát 5 tin/s và chưa phản ánh L1 ở lịch sử lớn. Đây là kịch bản lập lịch, chưa đo công suất.", "",
        "Dung lượng JSON ước theo byte mỗi tin từ tệp pilot. Cộng dung lượng state, checkpoint đã đo nếu có "
        "và 4 KiB dự phòng mỗi bài lưu hoặc phát. Chưa gồm lớp ảnh Docker, nhật ký, Kafka, các bản sao HDFS "
        "hay mức tăng bất thường lúc khôi phục. Dung lượng trống ổ báo cáo không phản ánh trực tiếp ổ đĩa ảo Docker.", "",
        "Thứ tự đề xuất là B0, B1, B2, B4, B5, B6 và B7. Mỗi kịch bản khởi đầu bằng S0 để đối chiếu "
        "đầu ra. B0 có ba lượt, các kịch bản khác hai lượt. B3 dùng lại số đo B7. "
        "Các lượt thử pilot, kiểm tra biên, phục hồi và cầu nối CPU nằm ngoài 165 lượt.", "",
        "[Chi phí theo từng tải](estimates.csv)", "",
    ]


def official_scores(rows, plans, chosen, folder):
    raw = {}
    measured = select(rows, mode="official")
    for engine, winner in chosen.items():
        data = select(measured, engine=engine)
        if any(not valid(r) or r.get("config") != winner["config"] or r.get("resource_cpu") != 8 for r in data):
            continue
        complete = True
        for p in plans:
            part = select(data, benchmark_id=p["benchmark_id"], scenario=p["scenario"])
            expected = [1, 2, 3] if p["benchmark_id"] == "B0" else [1, 2]
            if sorted(r["repeat_id"] for r in part) != expected or any(
                    r["input_message_count"] != p["count"] or r["historical_article_count"] != p["history"]
                    for r in part):
                complete = False
                break
        if not complete:
            continue

        def lat(label):
            return percentile(messages(select(data, scenario=label), "latency"), 95)

        recovery = values(select(data, benchmark_id="B5"), "recovery_time")
        trace_cpu = values(select(data, benchmark_id="B1"), "cpu_per_article")
        idle_ram = values(select(data, benchmark_id="B6"), "ram_avg")
        sustained = select(data, benchmark_id="B7")
        if (len(recovery) < 8 or len(trace_cpu) != 2 or len(idle_ram) != 2 or not lat("state5000")
                or any(r.get("classification") not in ("Stable", "Saturated", "Backlogged") for r in sustained)):
            continue
        rates = [rate for rate in (1, 5, 10) if len(select(sustained, offered_rate=rate,
                                                          classification="Stable")) == 2]
        raw[engine] = dict(latency=lat("trace"), cpu=mean(trace_cpu), ram=mean(idle_ram),
                           fault=median(recovery), state=lat("state20000") / lat("state5000"),
                           burst=lat("burst500"), throughput=10*max(rates, default=0),
                           simplicity=100-20*len(EXTRAS[engine]))
    ranking = []
    if len(raw) > 1:
        for engine, row in raw.items():
            normalized = {}
            for key, v in row.items():
                all_values = [r[key] for r in raw.values()]
                lo, hi = min(all_values), max(all_values)
                normalized[key] = v if key in ("throughput", "simplicity") else (
                    100*(hi-v)/(hi-lo) if hi > lo else 100)
            normalized["resources"] = mean([normalized["cpu"], normalized["ram"]])
            for context, w in WEIGHTS.items():
                dims = ("latency", "resources", "fault", "state", "burst", "throughput", "simplicity")
                score = sum(normalized[k]*weight for k, weight in zip(dims, w))/100
                ranking.append(dict(context=context, engine=engine, score=score, **normalized))
    if ranking:
        write_csv(folder / "scoring.csv", sorted(ranking, key=lambda r: (r["context"], -r["score"])))


def comparison(rows):
    selected = []
    for path in sorted((HERE.parent / "results/extension").glob("S0-B4-history-5000-*.json")):
        r = json.loads(path.read_bytes())
        if valid(r):
            selected.append(dict(r, version="V1", resource_cpu=4, cpu_cores=r["cpu_avg"]*.04))
    selected.extend(dict(r, version="V2") for r in select(rows, mode="bridge", engine="S0") if valid(r))
    for r in selected:
        r["lookup_ms"] = percentile(messages([r], "l1_lookup"), 95)
        r["active"] = percentile(messages([r], "active_l1"), 50)
        r["tag"] = f"{r['version']} · {r['resource_cpu']} CPU · {r['repeat_id']}"
    return selected


def charts(pilot, bridge, folder):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.ticker import MaxNLocator

    folder.mkdir(exist_ok=True)

    def draw(data, title, note, panels, filename):
        if not data:
            return
        fig, axes = plt.subplots(1, len(panels), figsize=(13, 5.75), sharey=True)
        fig.subplots_adjust(left=.15, right=.98, top=.715, bottom=.18, wspace=.2)
        fig.text(.04, .93, "PHASE 3   /   V2      •      KAFKA     ·     HDFS     ·     5 GiB",
                 color="#007866", weight="bold", fontsize=10)
        fig.text(.04, .84, title, color=INK, weight="bold", fontsize=18)
        fig.text(.04, .05, note, color="#466375", fontsize=10)
        for ax, (field, caption) in zip(axes, panels):
            ax.spines[:].set_visible(False)
            ax.grid(axis="x", color="#dce8ef")
            ax.set_axisbelow(True)
            ax.set_title(caption, color=INK, fontsize=11, weight="bold")
            ax.set_yticks(range(len(data)), [r["tag"] for r in data], fontsize=10)
            ax.tick_params(colors=INK, length=0, pad=6)
            ax.set_ylim(len(data)-.5, -.5)
            ax.xaxis.set_major_locator(MaxNLocator(nbins=3))
            ax.set_xlim(0, 1.48*max(values(data, field), default=1) or 1)
            for j, r in enumerate(data):
                v = r.get(field)
                if number(v):
                    ax.barh(j, v, color=COLORS[r["engine"]], height=.55)
                ax.annotate(fmt(v, 3 if field in ("cpu_per_article", "lookup_ms") else 2), (v or 0, j),
                            xytext=(3, 0), textcoords="offset points", va="center", fontsize=8, color=INK)
        fig.savefig(folder / filename, dpi=150)
        plt.close(fig)

    draw(pilot, "Pilot · 16 bài riêng, 5 bài/giây, 8 CPU",
         "Mỗi hàng là một cấu hình đạt kiểm tra. Dấu sao chỉ cấu hình được chọn. Pilot ngắn chưa xác nhận tải bền vững.",
         [("lag_at_stop", "Tin chờ khi dừng"), ("latency_p95", "P95 (ms)"),
          ("cpu_per_article", "Giây CPU/tin"), ("ram_peak", "RAM đỉnh (MiB)")], "pilot.png")
    if any(r["version"] == "V2" for r in bridge):
        draw(bridge, "S0 · 20 tin trên 5.000 bài lịch sử",
             "Mỗi hàng là một lượt. So sánh V1 với V2 cùng 4 CPU trước khi xem tác động của giới hạn 8 CPU.",
             [("latency_p95", "P95 (ms)"), ("lookup_ms", "Tra L1 P95 (ms)"),
              ("output_throughput", "Tin/giây"), ("cpu_cores", "Số lõi trung bình")], "bridge.png")


def progress(rows, folder):
    text = ["# Tiến độ V2", "", "Chỉ nhóm official tính vào 165 lượt. B3 dùng lại B7.", "",
            "| Nhóm | Lượt đạt | Thử lỗi |", "|---|---:|---:|"]
    for mode in MODES:
        part = select(rows, mode=mode)
        count = sum(map(valid, part))
        text.append(f"| {mode} | {count} | {len(part)-count} |")
    text.extend(["", "| Engine | B0 | B1 | B2 | B4 | B5 | B6 | B7 | Tổng |", "|---|---:|---:|---:|---:|---:|---:|---:|---:|"])
    for e in ENGINES:
        part = [r for r in select(rows, mode="official", engine=e) if valid(r)]
        nums = [len(select(part, benchmark_id=f"B{n}")) for n in (0, 1, 2, 4, 5, 6, 7)]
        text.append(f"| {e} | " + " | ".join(f"{x}/{y}" for x, y in zip(nums, (3, 2, 4, 4, 12, 2, 6)))
                    + f" | {sum(nums)}/33 |")
    (folder / "progress.md").write_text("\n".join(text)+"\n", encoding="utf8")


def report(edge_count):
    rows = load()
    if not rows:
        raise ValueError("No V2 results available")
    folder = HERE / "reports"
    folder.mkdir(exist_ok=True)
    progress(rows, folder)
    summarize(rows, folder)
    picked = freeze(rows, HERE / "frozen.json")
    pilots = sorted(select(rows, mode="pilot"), key=lambda r: (r["engine"], r["repeat_id"], r["filename"]))
    bridge = comparison(rows)
    accepted = []
    text = [
        "# V2 · Kết quả thử cấu hình", "",
        "[Tiến độ](progress.md) · [Tất cả lượt](runs.csv) · [Tổng hợp](summary.csv) · [JSON gốc](../results/)", "",
        "Mỗi cấu hình thử trên 16 bài riêng, 5 tin/giây trong 3,2 giây sau làm nóng. Hạn mức 8 CPU, 5 GiB. "
        "Chỉ xét lượt đúng đầu ra và đủ số đo. Ưu tiên lần lượt ít tin chờ khi dừng, P95 thấp, "
        "ít giây CPU/tin và RAM đỉnh thấp. Nếu bằng nhau lấy phương án đầu trong danh sách khóa trước. "
        "Ở cỡ mẫu này P95 hạng gần nhất là giá trị lớn nhất. Chưa thể kết luận về tải liên tục.", "",
        "| Engine · lượt | Partition | Worker | Lô | Trạng thái | Chờ | P95 ms | CPU s/tin | Đỉnh MiB | Khởi động s |",
        "|---|---:|---:|---:|---|---:|---:|---:|---:|---:|",
    ]
    for r in pilots:
        e = r["engine"]
        name = f"{e} · {r['repeat_id']}" + (" ★" if picked.get(e) is r else "")
        cfg = r["config"]
        if eligible(r):
            accepted.append(dict(r, tag=name))
        text.append(f"| [{name}](../results/pilot/{r['filename']}) | {cfg['partitions']} | {cfg['workers']} | "
                    f"{cfg['batch']} | {r['status']} | {fmt(r.get('lag_at_stop'), 0)} | "
                    f"{fmt(r.get('latency_p95'))} | {fmt(r.get('cpu_per_article'), 3)} | "
                    f"{fmt(r.get('ram_peak'))} | {fmt(r.get('startup_time'))} |")
    text.append("")
    if picked:
        text.extend(["★ [Cấu hình đã khóa](../frozen.json). Việc khóa cấu hình không khởi động thí nghiệm chính thức.", ""])
    else:
        text.extend(["Chưa khóa được cả năm engine. Cần thử đủ lưới và có ít nhất một cấu hình đạt cho mỗi engine.", ""])
    if accepted:
        text.extend(["![Kết quả pilot](figures/pilot.png)", ""])
    checks = [r for r in rows if r["mode"] in ("edges", "recovery")]
    if checks:
        text.extend(["## Kiểm tra biên và phục hồi", "",
                     "| Engine | Kịch bản | Trạng thái | Đúng | Thiếu | Trùng | Phục hồi s |",
                     "|---|---|---|---|---:|---:|---:|"])
        for r in checks:
            text.append(f"| [{r['engine']}](../results/{r['mode']}/{r['filename']}) | {r['scenario']} | "
                        f"{r['status']} | {r.get('correctness_status', '—')} | {fmt(r.get('missing_count'), 0)} | "
                        f"{fmt(r.get('duplicate_count'), 0)} | {fmt(r.get('recovery_time'))} |")
        text.append("")
    if any(r["version"] == "V2" for r in bridge):
        text.extend(["## S0 cùng 20 tin, 5.000 bài lịch sử", "",
                     "| Phiên bản · CPU · lượt | Lõi TB | Tin/s | P95 ms | L1 hoạt động P50 | Tra L1 P95 ms | RAM đỉnh MiB |",
                     "|---|---:|---:|---:|---:|---:|---:|"])
        for r in bridge:
            keys = ("cpu_cores", "output_throughput", "latency_p95", "active", "lookup_ms", "ram_peak")
            text.append(f"| {r['tag']} | " + " | ".join(fmt(r.get(k), 3) for k in keys) + " |")
        text.extend(["", "![So sánh S0](figures/bridge.png)", "",
                     "Hai lần chạy ở cùng ngân sách cho phép so sánh kiến trúc khi giữ hạn mức CPU. "
                     "So sánh 4 và 8 CPU trên V2 để xem ảnh hưởng tăng hạn mức. "
                     "Kết quả một máy với S0 không đủ để suy rộng cho framework khác hay cụm nhiều máy.", ""])
    charts(accepted, bridge, folder / "figures")
    if picked:
        plans = list(suite("official", edge_count=edge_count))
        text.extend(estimates(picked, plans, folder))
        official_scores(rows, plans, picked, folder)
    text.extend(["## Độ phức tạp vận hành", "",
                 "Theo [quy tắc đã công bố](../README.md), tiêu chí đơn giản trừ 5 trong 25 điểm cho mỗi loại phụ thuộc. "
                 "S1 dùng pool ngoài framework. S2 dùng IPC và changelog. S3 dùng JVM và checkpoint riêng. "
                 "S4 dùng JVM, IPC, checkpoint và pool. Chưa tính điểm tổng khi thiếu các lượt chính thức.", ""])
    (folder / "pilot.md").write_text("\n".join(text), encoding="utf8")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--edges", type=int, default=16)
    report(parser.parse_args().edges)
