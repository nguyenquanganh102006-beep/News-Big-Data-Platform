"""Offline analysis of one locked full-mode Phase 3 session."""
import argparse
from collections import defaultdict
import csv
import json
from math import ceil, isfinite
from pathlib import Path
import random
from statistics import mean, median, stdev

from phase3.scenarios import FAULTS, scenarios

ROOT = Path(__file__).resolve().parent
ENGINES = ("S0", "S1", "S2", "S3", "S4")
RESTART = (*FAULTS[:4], "F5", "F6")
CRITERIA = ("latency", "resources", "fault", "state", "burst", "throughput")
WEIGHTS = (30, 25, 20, 10, 10, 5)
RESOURCES = ("idle_cpu", "idle_ram", "trace_cpu_per_article", "trace_ram")
STAGES = ("latency", "queue", "processing", "preprocess", "feature", "l1", "candidate", "l2",
          "update", "write", "commit", "candidates")


def number(x):
    return type(x) in (int, float) and isfinite(x)


def values(rows, field):
    return [row[field] for row in rows if number(row.get(field))]


def messages(rows, field):
    return [m[field] for r in rows for m in r.get("messages") or [] if number(m.get(field))]


def percentile(data, p):
    if not data or (p == 99 and len(data) < 100):
        return None
    return sorted(data)[ceil(len(data)*p/100)-1]


def describe(data, *, across_runs=False):
    if not data:
        return dict(n=0)
    stats = dict(n=len(data), mean=mean(data), median=median(data),
                 sd=stdev(data) if len(data) > 1 else None, min=min(data), max=max(data),
                 p50=percentile(data, 50), p95=percentile(data, 95), p99=percentile(data, 99))
    if across_runs and len(data) >= 10:
        rng = random.Random(31)
        samples = sorted(mean(rng.choices(data, k=len(data))) for _ in range(2000))
        stats.update(mean_ci95_low=samples[49], mean_ci95_high=samples[1949])
    return stats


def write_csv(path, rows, columns=()):
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=columns or list(dict.fromkeys(k for row in rows for k in row)),
                                lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def read(session):
    rows, seen = [], set()
    for path in sorted(session.glob("*.json")):
        row = json.loads(path.read_bytes())
        if not isinstance(row, dict) or row.get("mode") != "full" or "benchmark_id" not in row:
            continue
        key = (row["engine"], row["benchmark_id"], row["scenario"], row["repeat_id"])
        # Retain every failed attempt under --resume. Never count two
        # completions for a single repeat as independent observations.
        if (key in seen and good(row)) or key[0] not in ENGINES:
            raise ValueError(f"Invalid or repeated key {key} in {path}")
        if good(row):
            seen.add(key)
        if number(row.get("cpu_seconds")) and row.get("processed_message_count"):
            row["cpu_per_article"] = row["cpu_seconds"] / row["processed_message_count"]
        rows.append(row)
    if not rows:
        raise ValueError("No full-mode results in the selected session")
    return rows


def good(row):
    return (row["status"] == "completed" and row.get("correctness_status") == "pass"
            and row.get("missing_count") == 0 and row.get("duplicate_count") == 0)


def groups(rows):
    table = defaultdict(list)
    for row in rows:
        table[row["engine"], row["benchmark_id"], row["scenario"]].append(row)
    return table


def tables(rows, folder):
    runs, summary, pooled = [], [], []
    for row in rows:
        runs.append({k: v for k, v in row.items() if not isinstance(v, (list, dict))})
    for (engine, family, scenario), part in sorted(groups(rows).items()):
        passed = [r for r in part if good(r)]
        header = dict(engine=engine, benchmark=family, scenario=scenario, attempts=len(part),
                      passed=len(passed), failed=len(part)-len(passed))
        fields = {k for r in passed for k, v in r.items() if number(v)} | {"output_throughput"}
        for field in sorted(fields - {"repeat_id", "random_seed", "run_id", "epoch"}):
            summary.append(dict(**header, metric=field, **describe(values(passed, field), across_runs=True)))
        for field in STAGES:
            pooled.append(dict(**header, metric=field, unit="articles" if field == "candidates" else "ms",
                               **describe(messages(passed, field))))
    write_csv(folder / "runs.csv", runs)
    write_csv(folder / "summary.csv", summary)
    write_csv(folder / "messages.csv", pooled)


def select(rows, benchmark, **filters):
    return [r for r in rows if r["benchmark_id"] == benchmark
            and all(r.get(k) == v for k, v in filters.items())]


def level(rows, field, highest=True):
    numbers = values(rows, field)
    target = (max(numbers) if highest else min(numbers)) if numbers else None
    return [r for r in rows if target is not None and r.get(field) == target]


def sustainable(rows):
    by_rate = defaultdict(list)
    for r in select(rows, "B3"):
        if number(r.get("offered_rate")):
            by_rate[r["offered_rate"]].append(r)
    ok = [rate for rate, part in by_rate.items() if {r["repeat_id"] for r in part} == {1, 2} and
          all(good(r) and r.get("sustainable") is True for r in part)]
    return max(ok, default=None)


def med(rows, field):
    data = values(rows, field)
    return median(data) if data and len(data) == len(rows) else None


def criteria(rows):
    trace, idle = select(rows, "B1", scenario="trace"), select(rows, "B6", scenario="idle")
    histories = select(rows, "B4")
    high, low = (percentile(messages(level(histories, "historical_article_count", large), "latency"), 95)
                 for large in (True, False))
    bursts = level(select(rows, "B2"), "input_message_count")
    recovery = [med(select(rows, "B5", scenario=name), "recovery_time") for name in RESTART]
    return dict(latency=percentile(messages(trace, "latency"), 95),
                idle_cpu=med(idle, "cpu_avg"), idle_ram=med(idle, "ram_avg"),
                trace_cpu_per_article=med(trace, "cpu_per_article"), trace_ram=med(trace, "ram_avg"),
                fault=mean(recovery) if None not in recovery else None,
                state=high/low if low and high is not None else None, largest_state_ms=high,
                burst=percentile(messages(bursts, "latency"), 95), throughput=sustainable(rows))


def weights():
    yield "base", WEIGHTS
    for i in (5, 2, 1):
        factor = (80-WEIGHTS[i]) / (100-WEIGHTS[i])
        yield CRITERIA[i], tuple(w+20 if j == i else w*factor for j, w in enumerate(WEIGHTS))
    yield "largest_state", WEIGHTS
    yield "burst_heavy", (10, 25, 20, 10, 30, 5)


def scores(eligible):
    """Min-max at criterion level. No extrapolation, imputation or default rank."""
    if len(eligible) < 2:
        return []
    normalized = defaultdict(dict)
    for key in next(iter(eligible.values())):
        data = [row[key] for row in eligible.values()]
        lo, hi = min(data), max(data)
        for engine, row in eligible.items():
            improvement = row[key]-lo if key == "throughput" else hi-row[key]
            normalized[engine][key] = 100 * improvement / (hi-lo) if hi > lo else 100
    results = []
    for name, w in weights():
        scenario = []
        for engine, norm in normalized.items():
            points = dict(norm, resources=mean(norm[key] for key in RESOURCES))
            if name == "largest_state":
                points["state"] = points["largest_state_ms"]
            total = sum(points[k]*weight for k, weight in zip(CRITERIA, w))/100
            scenario.append(dict(scenario=name, engine=engine, score=total,
                                 **{k: points[k] for k in CRITERIA}))
        for row in sorted(scenario, key=lambda x: -x["score"]):
            row["rank"] = 1 + sum(round(r["score"], 8) > round(row["score"], 8) for r in scenario)
            results.append(row)
    return results


def gate(rows):
    """Block comparisons across unequal data/budgets and explicitly list missing scenarios."""
    plans = {(s["benchmark_id"], s["scenario"]) for s in scenarios("full", 31)} if rows else set()
    plans.update((r["benchmark_id"], r["scenario"]) for r in rows)
    runs = groups(rows)
    eligibility, candidates = [], {}
    for engine in ENGINES:
        subset = [r for r in rows if r["engine"] == engine]
        problems = []
        if len(set(values(subset, "tuning"))) > 1:
            problems.append("multiple tuning configurations")
        if len(set(values(select(subset, "B4"), "historical_article_count"))) < 2:
            problems.append("B4 insufficient levels")
        for family, scenario in sorted(plans):
            part = runs[engine, family, scenario]
            reference = runs["S0", family, scenario]
            label = family + "/" + scenario
            repeats = {r["repeat_id"] for r in part if good(r)}
            if repeats != ({1, 2, 3} if family == "B0" else {1, 2}):
                problems.append(f"{label} n={len(repeats)}")
            if any(not good(r) for r in part):
                problems.append(f"{label} failure")
            if any(r.get("resource_budget") != "4CPU-5GiB" for r in part):
                problems.append(f"{label} budget")
            fields = ("dataset_hash", "historical_article_count", "input_message_count", "random_seed")
            ref_by_repeat = {r["repeat_id"]: r for r in reference if good(r)}
            for key in fields:
                if any(r.get(key) is None or r.get(key) != ref_by_repeat.get(r["repeat_id"], {}).get(key)
                       for r in part if good(r)):
                    problems.append(f"{label} {key}")
        raw = criteria([r for r in subset if good(r)])
        missing = [k for k, value in raw.items() if not number(value)]
        if missing:
            problems.append("null " + ", ".join(missing))
        if not problems:
            candidates[engine] = raw
        eligibility.append(dict(engine=engine, eligible=not problems, reasons=" | ".join(problems),
                                attempts=len(subset), passed=sum(map(good, subset)), **raw))
    return eligibility, scores(candidates)


COLORS = dict(zip(ENGINES, ["#1b5779", "#007866", "#ad5012", "#765190", "#bc3a50"]))
INK = "#13314b"


def charts(rows, directory):
    """Render only measured quantities. Missing values never become zero-height observations."""
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.ticker import MaxNLocator

    plt.rcParams.update({"svg.hashsalt": "phase3", "axes.spines.top": False, "axes.spines.right": False})
    directory.mkdir(parents=True, exist_ok=True)
    outputs = {}
    valid = [r for r in rows if good(r) and r.get("resource_budget") == "4CPU-5GiB"]
    trace = select(valid, "B1", scenario="trace")
    burst = select(valid, "B2")
    rates = select(valid, "B3")
    states = select(valid, "B4")
    faults = select(valid, "B5")
    idle = select(valid, "B6", scenario="idle")
    heavy = level(rates, "offered_rate")

    def chart(idx, part, title, ylabel, xlabel="", note=""):
        fig, ax = plt.subplots(figsize=(11.8, 6.1))
        fig.subplots_adjust(left=.1, right=.965, bottom=.215, top=.72)
        lengths = sorted(set(values(part, "input_message_count")))
        histories = sorted(set(values(part, "historical_article_count")))

        def span(nums):
            if not nums:
                return "?"
            return str(nums[0]) if len(nums) == 1 else f"{nums[0]}–{nums[-1]}"

        conditions = f"{span(lengths)} tin/lượt   ·   {span(histories)} bài lịch sử   ·   {len(part)} lượt"
        fig.text(.05, .93, f"PHASE 3    /    {idx:02d}      •      KAFKA    /    4 CPU    /    5 GiB",
                 weight="bold", color="#007866", fontsize=10)
        fig.text(.05, .84, title, fontsize=18, weight="bold", color=INK)
        fig.text(.05, .775, conditions, color="#4f6579", fontsize=11)
        fig.text(.05, .045, note, color="#4f6579", fontsize=10)
        ax.spines[:].set_visible(False)
        ax.set_axisbelow(True)
        ax.grid(axis="y", color="#dde7eb")
        ax.yaxis.set_major_locator(MaxNLocator(nbins=6))
        ax.tick_params(length=0, colors=INK, pad=7)
        ax.set_ylabel(ylabel, color=INK)
        ax.set_xlabel(xlabel, color=INK, labelpad=8)
        return fig, ax

    def save(idx, fig, ax, name):
        if not ax.has_data():
            plt.close(fig)
            return
        ax.set_ylim(bottom=0)
        handles, labels = ax.get_legend_handles_labels()
        if handles:
            fig.legend(handles, labels, bbox_to_anchor=(.975, .985), loc="upper right",
                       frameon=False, ncol=min(5, len(handles)), fontsize=9.5)
        stem = f"{idx:02d}_{name}"
        for ext in ("png", "svg"):
            fig.savefig(directory / f"{stem}.{ext}", dpi=140, facecolor="white", metadata={"Date": None}
                        if ext == "svg" else None)
        plt.close(fig)
        outputs[idx] = stem

    def series(data, engine):
        return [r for r in data if r["engine"] == engine]

    def bars(idx, name, data, title, unit, labels, fn, note):
        fig, ax = chart(idx, data, title, unit, note=note)
        for j, engine in enumerate(ENGINES):
            points = [(i + (j-2)*.162, fn(series(data, engine), key)) for i, key in enumerate(labels)]
            points = [(x, y) for x, y in points if number(y)]
            if points:
                x, y = zip(*points)
                ax.bar(x, y, width=.145, color=COLORS[engine], label=engine)
                for a, b in zip(x, y):
                    ax.annotate(f"{b:.3g}", (a, b), xytext=(0, 4), textcoords="offset points",
                                ha="center", fontsize=8, color=INK, rotation=90 if len(labels) > 3 else 0)
        ax.set_xticks(range(len(labels)), list(labels.values()), fontsize=9)
        ax.margins(y=.23)
        save(idx, fig, ax, name)

    def curves(idx, name, data, title, unit, field, xlabel, fn, note):
        fig, ax = chart(idx, data, title, unit, xlabel, note)
        for engine in ENGINES:
            part = series(data, engine)
            points = [(v, fn([r for r in part if r[field] == v])) for v in sorted(set(values(part, field)))]
            points = [(x, y) for x, y in points if number(y)]
            if points:
                x, y = zip(*points)
                ax.plot(x, y, marker="o", ms=5, label=engine, color=COLORS[engine])
        save(idx, fig, ax, name)

    bars(1, "latency", trace, "B1 · Độ trễ đầu cuối ở tốc độ gốc", "ms",
         {p: f"P{p}" for p in (50, 95, 99)}, lambda part, p: percentile(messages(part, "latency"), p),
         "Phân vị của toàn bộ tin từng engine. P99 chỉ hiển thị từ 100 quan sát. Đo từ lúc gửi đến khi ghi bền vững.")
    fig, ax = chart(2, trace, "B1 · Phân phối tích lũy độ trễ đầu cuối", "Tỷ lệ tích lũy (%)",
                    "Độ trễ (ms)", "Trace tốc độ gốc. Mỗi bậc biểu thị một tin đã ghi bền vững.")
    for engine in ENGINES:
        x = sorted(messages(series(trace, engine), "latency"))
        if x:
            ax.step([x[0], *x], [100*i/len(x) for i in range(len(x)+1)], where="post",
                    color=COLORS[engine], label=engine)
    save(2, fig, ax, "ecdf")
    bars(3, "stages", trace, "B1 · Thời gian trung vị mỗi công đoạn", "ms",
         dict(queue="Chờ", preprocess="Sơ chế", feature="Đặc trưng", l1="L1", candidate="Ứng viên",
              l2="L2", update="State", write="Ghi", commit="Commit"),
         lambda part, k: percentile(messages(part, k), 50),
         "Trung vị trên các tin có số đo của từng bước. Thời gian các bước có thể chồng lấn.")
    fig, ax = chart(4, rates, "B3 · Tốc độ gửi và tốc độ hoàn tất", "Tin hoàn tất/s", "Tốc độ gửi thực đo (tin/s)",
                    "Mỗi điểm biểu diễn một lượt. Tốc độ đầu ra tính từ tin đầu tiên được gửi đến lần ghi bền vững cuối.")
    for engine in ENGINES:
        pairs = [(r["achieved_input_rate"], r["output_throughput"]) for r in series(rates, engine)
                 if number(r.get("achieved_input_rate")) and number(r.get("output_throughput"))]
        if pairs:
            x, y = zip(*pairs)
            ax.scatter(x, y, label=engine, color=COLORS[engine], alpha=.8)
    save(4, fig, ax, "rates")
    bars(5, "sustainable", rates, "B3 · Mức tải duy trì được trong phép thử", "Tin/s",
         {"rate": "Tốc độ đặt cao nhất qua mọi lượt"}, lambda p, k: sustainable(p),
         "Cả hai lượt phải cùng đạt. Mức cao nhất đã thử chưa chứng minh giới hạn tuyệt đối.")
    for idx, data, name, title, note in [
        (6, heavy, "lag", "B3 · Hàng đợi tại tốc độ đặt cao nhất",
         "Mỗi đường là một lượt. Trục ngang tính từ mốc bắt đầu đo."),
        (14, select(faults, "B5", scenario="F6"), "fault_lag", "B5 · Hàng đợi khi đầu ra bị gián đoạn",
         "Mỗi đường là một lượt F6. Mốc 0 là lúc ngắt đầu ra, đường chấm là lúc khôi phục kết nối.")]:
        fig, ax = chart(idx, data, title, "Tin chờ xử lý", "Giây", note)
        used = set()
        for row in data:
            offset = row.get("failure_time") if idx == 14 else 0
            lag = row.get("lag") or []
            if not number(offset) or not lag or (idx == 14 and not number(row.get("restored_time"))):
                continue
            points = [(sec-offset, count) for sec, count in lag if number(sec) and number(count)]
            if not points:
                continue
            x, y = zip(*points)
            e = row["engine"]
            ax.step(x, y, where="post", color=COLORS[e], alpha=.65, lw=1.4, label=e if e not in used else None)
            used.add(e)
            if idx == 14:
                ax.axvline(row["restored_time"]-offset, color=COLORS[e], ls=":", lw=1)
        if idx == 14 and used:
            ax.axvline(0, color=INK, ls="--", lw=1.2)
        save(idx, fig, ax, name)
    bars(7, "drain", burst, "B2 · Thời gian giải phóng hàng đợi", "Giây",
         {n: f"{n} tin" for n in sorted(set(values(burst, "input_message_count")))},
         lambda part, n: med([r for r in part if r["input_message_count"] == n], "backlog_drain_time"),
         "Trung vị theo lượt, tính từ khi kết thúc gửi đợt tin đến khi hàng đợi được xử lý hết.")
    curves(8, "burst", burst, "B2 · P95 độ trễ đầu cuối theo cỡ đợt", "ms",
           "input_message_count", "Số tin trong đợt", lambda p: percentile(messages(p, "latency"), 95),
           "Phân vị tính trên tất cả tin hợp lệ ở cùng cỡ đợt.")
    for i, key, label in [(9, "latency", "Độ trễ đầu cuối"), (10, "candidate", "Truy xuất ứng viên"),
                          (11, "l2", "Ghép sự kiện L2"), (12, "ram_peak", "RAM đỉnh")]:
        curves(i, key + "_state", states, f"B4 · {label} theo kích thước lịch sử",
               "MiB" if i == 12 else "ms", "historical_article_count", "Số bài lịch sử",
               lambda p: med(p, key) if i == 12 else percentile(messages(p, key), 95),
               "Trung vị RAM đỉnh theo lượt." if i == 12 else "P95 trên các tin có số đo tại từng mức lịch sử.")
    bars(13, "recovery", faults, "B5 · Thời gian phục hồi theo sự cố", "Giây",
         {name: name for name in RESTART},
         lambda p, scenario: med([r for r in p if r["scenario"] == scenario], "recovery_time"),
         "Trung vị theo lượt có kết quả đúng. F3 và F4 kiểm tra phát lại và tin muộn.")
    fault_counts = [r for r in select(rows, "B5") if r["status"] in ("completed", "incorrect")]
    bars(15, "anomalies", fault_counts, "B5 · Kiểm tra đầu ra sau sự cố", "Số tin",
         dict(missing_count="Thiếu", duplicate_count="Trùng đầu ra"),
         lambda p, k: sum(values(p, k)) if p and len(values(p, k)) == len(p) else None,
         "Tổng theo các lượt đã kiểm tra, kể cả đầu ra sai. Tách bản phát lại có chủ đích.")
    for idx, name, data, metric, title, unit in [
            (16, "idle_cpu", idle, "cpu_avg", "B6 · CPU khi chờ tin", "%"),
            (17, "idle_ram", idle, "ram_avg", "B6 · RAM khi chờ tin", "MiB"),
            (18, "cpu_article", trace, "cpu_per_article", "B1 · CPU cho mỗi tin", "Giây CPU/tin"),
            (19, "heavy_ram", heavy, "ram_peak", "B3 · RAM đỉnh ở mức tải cao nhất", "MiB"),
            (20, "startup", trace, "startup_time", "B1 · Thời gian khởi động", "Giây")]:
        bars(idx, name, data, title, unit, {metric: "Trung vị theo lượt"}, med,
             "Phạm vi tiến trình xử lý. Dùng cùng ngân sách CPU và RAM giữa các công nghệ.")
    return outputs


def report(session, folder):
    rows = read(session)
    folder.mkdir(parents=True, exist_ok=True)
    tables(rows, folder)
    eligibility, ranking = gate(rows)
    write_csv(folder / "eligibility.csv", eligibility)
    write_csv(folder / "ranking.csv", ranking, ("scenario", "engine", "score", *CRITERIA, "rank"))
    plots = charts(rows, folder / "figures")
    text = [
        "# Phân tích các phép đo Streaming", "",
        f"Phiên `{session.name}` có {len(rows)} lượt full, {sum(map(good, rows))} lượt qua kiểm tra. "
        "Các lượt quick và pilot không được tính. [Chi tiết từng lượt](runs.csv) giữ trạng thái lỗi. "
        "[Thống kê theo lượt](summary.csv) và [thống kê theo tin](messages.csv) dùng lượt qua kiểm tra.", "",
        "Số liệu theo lượt gồm trung bình, trung vị, độ lệch chuẩn mẫu, min, max và phân vị. "
        "Khi có từ 10 lượt, khoảng 95% cho trung bình dùng bootstrap 2.000 lần, seed 31. "
        "Phân vị theo tin dùng hạng làm tròn lên trên toàn bộ tin có số đo cùng kịch bản. "
        "P99 chỉ xuất hiện từ 100 mẫu và cần thận trọng với phần đuôi. Cột rỗng là chưa đo hoặc không đủ mẫu.", "",
        "## Điều kiện so sánh", "",
        "Mỗi cấu hình cần vượt B0, đủ ba lượt B0 và hai lượt độc lập mỗi kịch bản B1–B6 trong giới hạn 4 CPU, "
        "5 GiB. Kiểm tra gồm hash dữ liệu, số bài lịch sử, số tin, kết quả so với S0, tin thiếu và đầu ra trùng. "
        "Các số đo của lượt thành công vẫn được mô tả khi cấu hình chưa đủ điều kiện xếp hạng.", "",
        "| Cấu hình | Đạt / lượt ghi nhận | Đủ dữ liệu chấm điểm |",
        "|---|---:|---|",
    ]
    for item in eligibility:
        text.append(f"| {item['engine']} | {item['passed']} / {item['attempts']} | "
                    f"{'Có' if item['eligible'] else 'Không'} |")
    text.extend([
        "", "Xem các giá trị đầu vào và lý do loại trong [eligibility.csv](eligibility.csv).", "",
        "## Định nghĩa điểm và độ nhạy", "",
        "| Tiêu chí | Trọng số | Đại lượng |", "|---|---:|---|",
        "| Độ trễ thực | 30% | P95 đầu cuối (ms) của B1 trace tốc độ gốc |",
        "| Tài nguyên | 25% | Trung bình bốn điểm từ trung vị CPU và RAM rỗi, CPU-giây/tin và RAM của B1 trace |",
        "| Phục hồi | 20% | Trung bình các trung vị giây phục hồi của bốn điểm lỗi F1–F2, F5 và F6 |",
        "| Lịch sử | 10% | Tỷ lệ P95 đầu cuối ở lịch sử lớn nhất so với nhỏ nhất trong B4 |",
        "| Dồn tải | 10% | P95 đầu cuối ở đợt lớn nhất trong B2 |",
        "| Thông lượng | 5% | Tốc độ đặt cao nhất qua mọi lượt kiểm tra bền vững trong B3 |", "",
        "Chuẩn hóa min–max trên cấu hình đủ dữ liệu. Thông lượng càng cao càng tốt, các chi phí càng thấp càng tốt. "
        "Giá trị tốt nhất nhận 100 điểm, kém nhất nhận 0, nội suy tuyến tính giữa hai mức. Khi bằng nhau tất cả "
        "nhận 100. Số đo 0 được giữ nguyên, mẫu số 0 hoặc thiếu chỉ số khiến cấu hình chưa được chấm. "
        "Không có SLO dùng để biến điểm tương đối này thành cam kết hiệu năng.", "",
        "Các phép thử độ nhạy tăng riêng trọng số thông lượng, phục hồi hoặc tài nguyên 20 điểm phần trăm, "
        "giảm các trọng số khác theo tỷ lệ. Trường hợp lịch sử lớn thay tỷ lệ tăng bằng P95 tuyệt đối tại mức lớn nhất. "
        "Trường hợp dồn tải chuyển 20 điểm phần trăm từ độ trễ thực sang B2. Chênh lệch điểm nhỏ phải được "
        "đọc cùng biến động giữa các lượt.", "",
    ])
    if ranking:
        text.extend(["[Điểm từng tiêu chí](ranking.csv)", "", "| Kịch bản | Cấu hình | Điểm | Hạng |",
                     "|---|---|---:|---:|"])
        for item in ranking:
            text.append(f"| {item['scenario']} | {item['engine']} | {item['score']:.2f} | {item['rank']} |")
    else:
        text.append("Chưa có ít nhất hai cấu hình đủ dữ liệu để xếp hạng.")
    text.extend(["", "## Biểu đồ từ các lượt đo", ""])
    for idx in range(1, 21):
        if idx in plots:
            name = plots[idx]
            text.append(f"- [{name}](figures/{name}.png) · [SVG](figures/{name}.svg)")
        else:
            text.append(f"- {idx:02d} chưa đủ dữ liệu hợp lệ.")
    (folder / "analysis.md").write_text("\n".join(text) + "\n", encoding="utf8")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("session", type=Path)
    parser.add_argument("--out", type=Path, default=ROOT / "reports")
    args = parser.parse_args()
    report(args.session if args.session.is_dir() else ROOT / "results" / args.session, args.out)
