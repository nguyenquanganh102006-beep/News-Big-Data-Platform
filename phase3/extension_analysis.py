"""Read-only input analysis for the locked 120-second B7 and extended B4."""
import argparse
from collections import defaultdict
import json
from pathlib import Path
from statistics import mean, median

from phase3.analysis import (
    COLORS, CRITERIA, ENGINES, INK, RESOURCES, ROOT, STAGES, WEIGHTS, criteria,
    describe, gate, good, groups, med, messages, number, percentile, read, select,
    values, write_csv,
)
from phase3.extension_plan import DURATION as WINDOW, RATES, plans

HISTORY = (50, 400, 800, 5000, 20000)
PLANS = [(p["benchmark_id"], p["scenario"]) for p in plans()]
CONTEXTS = ("current", "expanded", "continuous")
LEVELS = ("Stable", "Backlogged", "Saturated")


def extension(folder):
    rows, seen = [], set()
    for path in sorted(folder.glob("*.json")):
        row = json.loads(path.read_bytes())
        if not isinstance(row, dict) or row.get("mode") != "extension" or "benchmark_id" not in row:
            continue
        key = (row["engine"], row["benchmark_id"], row["scenario"], row["repeat_id"])
        if key[0] not in ENGINES or key[1:3] not in PLANS or key[3] not in (1, 2):
            raise ValueError(f"Unexpected run {path}")
        if good(row):
            if key in seen:
                raise ValueError(f"Repeated completed run {key}")
            seen.add(key)
        rows.append(row)
    if not rows:
        raise ValueError("No extension results. Do not use smoke tests or pilots.")
    return rows


def scope(row):
    if not good(row) or row.get("resource_budget") != "4CPU-5GiB":
        return False
    if row["benchmark_id"] == "B7":
        rate = RATES[row["scenario"]]
        return (row.get("producer_ok") is True and row.get("classification") in LEVELS
                and row.get("measurement_seconds") == WINDOW and row.get("historical_article_count") == 5000
                and row.get("offered_rate") == rate and row.get("input_message_count") == WINDOW*rate
                and row.get("processed_message_count") == WINDOW*rate)
    return row["benchmark_id"] == "B4" and row.get("input_message_count") == 20


def normalized(data):
    """Score only observed metrics. No stable rate in a complete suite earns zero points."""
    result = defaultdict(dict)
    for key in next(iter(data.values())):
        observed = [item[key] for item in data.values() if number(item[key])]
        for engine, item in data.items():
            v = item[key]
            if v is None and key in ("b3", "b7"):
                result[engine][key] = 0
                continue
            lo, hi = min(observed), max(observed)
            delta = v-lo if key in ("b3", "b7") else hi-v
            result[engine][key] = 100 * delta/(hi-lo) if hi != lo else 100
    return result


def ranking(raw):
    if len(raw) < 2:
        return []
    norm = normalized(raw)
    ranks = []
    for name, load in zip(CONTEXTS, RATES):
        scores = []
        for engine, v in norm.items():
            efficiency = mean([v[load+"_cpu"], v[load+"_ram"]])
            if name == "current":
                efficiency = mean([efficiency, mean(v[k] for k in RESOURCES)])
            points = dict(latency=v["latency" if name == "current" else load+"_p95"],
                          resources=efficiency, fault=v["fault"], state=v["state"],
                          burst=v["drain" if name == "continuous" else "burst"],
                          throughput=mean([v["b3"], v["b7"]]))
            score = sum(w*points[k] for k, w in zip(CRITERIA, WEIGHTS))/100
            scores.append(dict(context=name, engine=engine, score=score, **points))
        for item in sorted(scores, key=lambda r: -r["score"]):
            item["rank"] = 1 + sum(round(s["score"], 8) > round(item["score"], 8) for s in scores)
            ranks.append(item)
    return ranks


def decision(old, extra):
    previous, _ = gate(old)
    index = groups(extra)
    qualified, details = {}, []
    for record in previous:
        e = record["engine"]
        base = [r for r in old if r["engine"] == e and good(r)]
        new = [r for r in extra if r["engine"] == e and scope(r)]
        reasons = [s for s in record["reasons"].split(" | ") if s and s != "null throughput"]
        if any(r.get("sustainable") not in (True, False) for r in select(base, "B3")):
            reasons.append("B3 incomplete")
        if len(set(values(base+new, "tuning"))) != 1:
            reasons.append("changed tuning")
        if len(set(values(select(new, "B7"), "historical_article_count"))) != 1:
            reasons.append("B7 mixed or missing history")
        reference_fields = ("dataset_hash", "initial_state_hash", "historical_article_count",
                            "input_message_count", "random_seed", "audit")
        for family, label in PLANS:
            part = index[e, family, label]
            if {r["repeat_id"] for r in part if scope(r)} != {1, 2}:
                reasons.append(f"{label} incomplete")
            if any(not scope(r) for r in part):
                reasons.append(f"{label} invalid attempt")
            reference = {r["repeat_id"]: r for r in index["S0", family, label] if scope(r)}
            if any(r.get(key) is None or r[key] != reference.get(r["repeat_id"], {}).get(key)
                   for key in reference_fields for r in part if scope(r)):
                reasons.append(f"{label} reference mismatch")
        raw = criteria(base + select(new, "B4"))
        raw["b3"] = raw.pop("throughput")
        stable = []
        for load, rate in RATES.items():
            part = select(new, "B7", scenario=load)
            raw[load+"_p95"] = percentile(messages(part, "latency"), 95)
            raw[load+"_cpu"] = med(part, "cpu_per_article")
            raw[load+"_ram"] = med(part, "ram_avg")
            if len(part) == 2 and all(r["classification"] == "Stable" for r in part):
                stable.append(rate)
        raw["b7"] = max(stable, default=None)
        raw["drain"] = med(select(new, "B7", scenario="Extreme"), "backlog_drain_time")
        required = [k for k, v in raw.items() if k not in ("b3", "b7") and not number(v)]
        if required:
            reasons.append("missing " + ", ".join(required))
        if not reasons:
            qualified[e] = raw
        details.append(dict(engine=e, eligible=not reasons, reasons=" | ".join(reasons), **raw))
    return details, ranking(qualified)


def aggregate(rows, folder):
    attempts, summary, pooled, timeline = [], [], [], []
    counts = ("active_l1", "active_l2", "candidate_index_count", "dense_calls", "dense_chunks", "tfidf_rows")
    fields = (*STAGES, *counts, "dense_ms", "l1_lookup", "l1_decision")
    for row in rows:
        record = {k: v for k, v in row.items() if not isinstance(v, (list, dict))}
        record["valid"] = scope(row)
        if row.get("messages"):
            for key in ("l1", "candidate", "l2", "update", "write"):
                record["observed_" + key] = len(messages([row], key))
            for key in ("skipped", "duplicate", "entered_l2"):
                flags = [m[key] for m in row["messages"] if m.get(key) is not None]
                if flags:
                    record["articles_" + key] = sum(flags)
            calls = messages([row], "dense_calls")
            if calls:
                record["dense_invocations"] = sum(calls)
                record["articles_with_dense"] = sum(v > 0 for v in calls)
        attempts.append(record)
        for category in ("intervals", "drain_intervals"):
            for point in row.get(category) or []:
                timeline.append(dict(run_id=row["run_id"], category=category, valid=scope(row), **point))
    for (engine, family, label), part in sorted(groups(rows).items()):
        valid = [r for r in part if scope(r)]
        header = dict(engine=engine, benchmark=family, scenario=label, attempts=len(part),
                      valid=len(valid), excluded=len(part)-len(valid))
        metrics = {k for r in valid for k, v in r.items() if number(v)} | {"output_throughput"}
        for key in sorted(metrics - {"random_seed", "repeat_id"}):
            stats = values(valid, key)
            summary.append(dict(**header, metric=key, **describe(stats),
                                abs_diff=abs(stats[1]-stats[0]) if len(stats) == 2 else None))
        for key in fields:
            unit = "count" if key in counts or key == "candidates" else "ms"
            pooled.append(dict(**header, metric=key, unit=unit, **describe(messages(valid, key))))
    for name, data in [("runs", attempts), ("summary", summary), ("messages", pooled), ("intervals", timeline)]:
        write_csv(folder / f"{name}.csv", data)


def paired(rows):
    return [r for part in groups(rows).values() if len(part) == 2
            and {r["repeat_id"] for r in part} == {1, 2} and all(map(scope, part)) for r in part]


def charts(rows, folder):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.lines import Line2D
    from matplotlib.patches import Rectangle
    from matplotlib.ticker import MaxNLocator

    plt.rcParams["svg.hashsalt"] = "phase3-extended"
    folder.mkdir(parents=True, exist_ok=True)
    pairs = paired(rows)
    outputs = {}
    line_markers = dict(zip(ENGINES, "os^DP"))

    def start(i, title, note, panels=1):
        fig, axes = plt.subplots(1, panels, figsize=(13, 6.25), squeeze=False)
        fig.subplots_adjust(left=.09, right=.975, top=.71, bottom=.215, wspace=.24)
        fig.text(.045, .93, f"STREAMING    /    {i:02d}     •     4 CPU    /    5 GiB    •    2 LƯỢT",
                 fontsize=10, weight="bold", color="#007866")
        fig.text(.045, .845, title, fontsize=19, weight="bold", color=INK)
        context = ("B4   ·   20 tin mỗi lượt, đo tới khi ghi xong   ·   50, 400, 800, 5.000 và 20.000 bài lịch sử"
                   if i <= 6 else
                   f"B7   ·   5.000 bài lịch sử   ·   {WINDOW} giây   ·   Normal 120, High 600 và Extreme 1.200 tin mỗi lượt")
        fig.text(.045, .78, context, color="#506779", fontsize=11)
        fig.text(.045, .046, note, color="#506779", fontsize=10)
        for ax in axes[0]:
            ax.set_axisbelow(True)
            ax.grid(axis="y", color="#deeaef")
            ax.spines[:].set_visible(False)
            ax.tick_params(length=0, pad=7, colors=INK)
            ax.yaxis.set_major_locator(MaxNLocator(nbins=6))
        return fig, axes[0]

    def save(i, stem, fig, axes, legend=True):
        if not any(ax.has_data() for ax in axes):
            plt.close(fig)
            return
        if legend:
            present = {name for ax in axes for name in ax.get_legend_handles_labels()[1]}
            handles = [Line2D([], [], label=e, color=COLORS[e], marker=line_markers[e])
                       for e in ENGINES if e in present]
            fig.legend(handles=handles, frameon=False, loc="upper right", bbox_to_anchor=(.98, .985), ncol=5)
        name = f"{i:02d}_{stem}"
        fig.savefig(folder / (name + ".png"), dpi=145)
        fig.savefig(folder / (name + ".svg"), metadata={"Date": None})
        outputs[i] = name
        plt.close(fig)

    def curve(ax, e, points):
        if any(number(y) for _, y in points):
            x, y = zip(*points)
            ax.plot(x, y, color=COLORS[e], label=e, marker=line_markers[e], ms=5, lw=1.7, alpha=.88)
            ax.set_ylim(bottom=0)

    for i, key, title, unit, method in [
        (1, "latency", "P95 độ trễ đầu cuối theo lịch sử", "ms", "p95"),
        (2, "ram_peak", "RAM đỉnh theo lịch sử", "MiB", "avg"),
        (3, "l1", "P95 thời gian khử trùng L1 theo lịch sử", "ms", "p95"),
        (4, "l2", "P95 thời gian ghép sự kiện L2 theo lịch sử", "ms", "p95"),
        (6, "state_init_seconds", "Thời gian khởi tạo trạng thái theo lịch sử", "Giây", "avg"),
        (7, "measurement_throughput", "Tốc độ hoàn tất trong thời gian phát tin", "Tin/giây", "avg"),
        (12, "latency", "P95 độ trễ đầu cuối theo tốc độ đặt", "ms", "p95"),
        (13, "backlog_drain_time", "Thời gian xử lý hết hàng đợi sau đợt phát", "Giây", "avg"),
        (14, "cpu_per_article", "Giây CPU cho mỗi tin khi tăng tải", "Giây CPU/tin", "avg"),
    ]:
        state = i <= 6
        levels = HISTORY if state else tuple(RATES.values())
        family, field = ("B4", "historical_article_count") if state else ("B7", "offered_rate")
        note = ("P95 tính trên tất cả tin có số đo ở hai lượt." if method == "p95" else "Trung bình hai lượt.")
        note += (" Các mức lịch sử cách đều trên hình. Quy mô không biểu thị số ứng viên." if state
                 else " Chỉ vẽ cặp hợp lệ. Tên tải là tên kịch bản thử.")
        if i == 6:
            note = "Trung bình hai lượt khôi phục trạng thái, tách khỏi thời gian dựng lịch sử và xử lý tin."
        fig, axes = start(i, title, note)
        ax = axes[0]
        ticks = list(range(len(levels))) if state else levels
        labels = ([f"{n:,}".replace(",", ".") for n in levels] if state else
                  [f"{name} · {rate}" for name, rate in RATES.items()])
        ax.set_xticks(ticks, labels)
        ax.set_xlabel("Số bài lịch sử" if state else "Tốc độ đặt (tin/giây)", labelpad=8)
        ax.set_ylabel(unit)
        for engine in ENGINES:
            points = []
            for tick, n in zip(ticks, levels):
                part = select(pairs, family, engine=engine, **{field: n})
                value = percentile(messages(part, key), 95) if method == "p95" else med(part, key)
                points.append((tick, value))
            curve(ax, engine, points)
        save(i, key, fig, axes)

    fig, axes = start(5, "Số ứng viên lấy ra và thời gian ghép L2",
                      "Mỗi điểm là một bài có cả hai số đo. Các bài không đi qua truy xuất ứng viên được bỏ trống.")
    ax = axes[0]
    for engine in ENGINES:
        points = [(m["candidates"], m["l2"]) for r in select(pairs, "B4", engine=engine)
                  for m in r["messages"] if number(m.get("candidates")) and number(m.get("l2"))]
        if points:
            x, y = zip(*points)
            ax.scatter(x, y, color=COLORS[engine], label=engine, marker=line_markers[engine], alpha=.65)
    ax.xaxis.set_major_locator(MaxNLocator(integer=True))
    ax.set_xlabel("Số ứng viên thực tế", labelpad=8)
    ax.set_ylabel("Thời gian ghép L2 (ms)")
    save(5, "candidates", fig, axes)

    for i, field, title, unit in [(8, "lag", "Số tin còn chờ xử lý", "Tin"),
                                  (9, "latency_p95", "P95 độ trễ đầu cuối theo thời gian", "ms"),
                                  (10, "cpu", "Mức sử dụng CPU theo thời gian", "% ngân sách"),
                                  (11, "ram", "Bộ nhớ theo thời gian", "MiB")]:
        fig, axes = start(i, title, "Mỗi đường là một lượt, mỗi mốc kết thúc một khoảng 10 giây. "
                         "Chỉ tính giai đoạn phát liên tục.", panels=3)
        for ax, (load, rate) in zip(axes, RATES.items()):
            ax.set_title(f"{load} · {rate} tin/giây", color=INK, fontsize=10, weight="bold")
            ax.set_xlabel("Giây", labelpad=8)
            ax.set_ylabel(unit)
            ax.set_xticks(range(0, WINDOW+1, 30))
            for r in select(pairs, "B7", scenario=load):
                curve(ax, r["engine"], [(pt["seconds"], pt.get(field)) for pt in r["intervals"]])
        save(i, field, fig, axes)

    fig, axes = start(15, "Kết quả duy trì tải ở từng lượt",
                      "Không đạt tốc độ gửi được ghi riêng với tình trạng quá tải. Dấu — biểu thị chưa có kết quả.")
    ax = axes[0]
    shades = {"Stable": "#006b5f", "Backlogged": "#905500", "Saturated": "#ab3d22", "Failed": "#743d69",
              "Invalid input": "#475c6c"}
    ax.grid(False)
    ax.set_xticks(range(6), [f"{name} · lượt {i}" for name in RATES for i in (1, 2)])
    ax.set_yticks(range(5), ENGINES)
    ax.set_xlim(-.5, 5.5)
    ax.set_ylim(4.5, -.5)
    for i, engine in enumerate(ENGINES):
        for j, load in enumerate(RATES):
            for repeat in (1, 2):
                part = select(rows, "B7", engine=engine, scenario=load, repeat_id=repeat)
                x = 2*j + repeat - 1
                label = "—"
                if part:
                    label = "Failed"
                    if len(part) == 1 and scope(part[0]):
                        label = part[0]["classification"]
                    elif any(r.get("producer_ok") is False for r in part):
                        label = "Invalid input"
                    ax.add_patch(Rectangle((x-.48, i-.46), .96, .92, fc=shades[label]))
                ax.text(x, i, label, color="white" if part else INK, weight="bold", ha="center", va="center")
    save(15, "classification", fig, axes, legend=False)
    return outputs


def fmt(n):
    return f"{n:.3f}".replace(".", ",") if number(n) else "—"


def describe_pairs(rows):
    text = [
        "## B4 · Lịch sử và tập ứng viên", "",
        "Mỗi dòng gồm hai lượt, mỗi lượt phát lại 20 tin. Phân vị dùng các tin có phép đo trong cả hai lượt. "
        "RAM là trung bình hai đỉnh. Cột L1 và L2 hoạt động là trung bình theo tin trong cửa sổ thời gian. "
        "Cột ứng viên chỉ tính khi thuật toán truy xuất. Những phép đo mới chưa có ở ba mức lịch sử cũ.", "",
        "| Engine | Lịch sử | P95 đầu cuối ms | P95 L1 ms | P95 L2 ms | RAM MiB | Khởi tạo s | L1 hoạt động | L2 hoạt động | Ứng viên TB | Gọi dense |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for n in HISTORY:
        for engine in ENGINES:
            part = select(rows, "B4", engine=engine, historical_article_count=n)
            if not part:
                continue
            fields = [percentile(messages(part, k), 95) for k in ("latency", "l1", "l2")]
            fields += [med(part, k) for k in ("ram_peak", "state_init_seconds")]
            for k in ("active_l1", "active_l2", "candidates"):
                data = messages(part, k)
                fields.append(mean(data) if data else None)
            dense = messages(part, "dense_calls")
            text.append(f"| {engine} | {n} | " + " | ".join(map(fmt, fields))
                        + f" | {sum(dense) if dense else '—'} |")
    text.extend([
        "", "## B7 · Tải liên tục", "",
        "P95 tính trên mọi tin đã xử lý, gồm cả tin ghi sau khi dừng phát. Tốc độ đầu ra chỉ tính trong "
        f"{WINDOW} giây. Các đại lượng khác là trung bình hai lượt. Phân loại giữ riêng từng lượt theo thứ tự.", "",
        "| Tải | Engine | Gửi tin/s | Ghi tin/s | P95 ms | Tăng hàng đợi tin/s | Tin chờ khi dừng | Xả hàng s | CPU s/tin | RAM MiB | Phân loại 1 / 2 |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|",
    ])
    for load in RATES:
        for engine in ENGINES:
            part = sorted(select(rows, "B7", engine=engine, scenario=load), key=lambda r: r["repeat_id"])
            if not part:
                continue
            fields = [med(part, "achieved_input_rate"), med(part, "measurement_throughput"),
                      percentile(messages(part, "latency"), 95)]
            fields += [med(part, key) for key in ("lag_growth", "lag_at_stop", "backlog_drain_time",
                                                 "cpu_per_article", "ram_avg")]
            classes = " / ".join(r["classification"] for r in part)
            text.append(f"| {load} | {engine} | " + " | ".join(map(fmt, fields)) + f" | {classes} |")
    return text


def report(old, extra, folder):
    folder.mkdir(parents=True, exist_ok=True)
    rows = select(old, "B4") + extra
    aggregate(rows, folder)
    eligibility, ranked = decision(old, extra)
    write_csv(folder / "eligibility.csv", eligibility)
    write_csv(folder / "ranking.csv", ranked, ("context", "engine", "score", *CRITERIA, "rank"))
    outputs = charts(rows, folder / "figures")
    text = [
        "# Mở rộng Phase 3 · Đo trạng thái và tải liên tục", "",
        f"Đã ghi nhận {len(old)} lượt thử gốc và {len(extra)} lượt thử bổ sung. "
        f"Có {sum(scope(r) for r in extra)}/50 lượt bổ sung đủ điều kiện đo. "
        "Bảng so sánh chỉ dùng cặp đủ hai lượt đạt. Dấu — là chưa có số đo. "
        "Các lượt lỗi, không đạt tốc độ gửi hoặc thiếu lượt đi kèm được giữ ở CSV.", "",
        "[Theo lượt](runs.csv) · [Thống kê theo lượt](summary.csv) · [Theo tin](messages.csv) · "
        "[Từng khoảng thời gian](intervals.csv) · [Điều kiện](eligibility.csv) · [Điểm](ranking.csv)", "",
        *describe_pairs(paired(rows)), "",
        "## Điều kiện và phân tích độ nhạy", "",
        "Mỗi công nghệ cần đủ kết quả đúng so với S0, không mất hoặc trùng đầu ra, cùng bộ dữ liệu, "
        "cấu hình đã khóa và cùng hạn mức. B7 phải đạt nhịp gửi và xử lý hết hàng đợi. "
        "Bảng điều kiện ghi lại chỉ số và lý do loại. Chỉ xếp hạng khi có ít nhất hai ứng viên.", "",
        "Giữ nguyên sáu trọng số. Độ trễ 30%, tài nguyên 25%, phục hồi 20%, quy mô trạng thái 10%, "
        "dồn tải 10% và thông lượng 5%. Phục hồi dùng trung bình các trung vị F1, F2 ở cả hai điểm lỗi, F5 và F6. "
        "Quy mô trạng thái dùng tỷ lệ P95 đầu cuối 20.000/50 bài. Điểm thông lượng chia đều cho "
        "mức B3 duy trì được và mức B7 Stable ở cả hai lượt. Đây là mức cao nhất đã xác nhận trong phép thử.", "",
        "Chuẩn hóa min–max từng đại lượng trên các ứng viên đủ dữ liệu. Chi phí càng thấp càng tốt, "
        "riêng thông lượng càng cao càng tốt. Cùng giá trị nhận 100 điểm. Nếu mọi tải đã được đo đủ "
        "và không tải nào đạt bền vững thì tiêu chí con đó nhận 0 điểm, ô tốc độ để trống. "
        "Thiếu phép đo bắt buộc hoặc có mẫu số bằng 0 thì chưa chấm.", "",
        "| Bối cảnh | Độ trễ đầu cuối | Tài nguyên | Dồn tải |", "|---|---|---|---|",
        "| current | P95 B1 trace | 50% điểm tài nguyên gốc từ B6 và B1, 50% điểm B7 Normal | P95 đợt B2 lớn nhất |",
        "| expanded | P95 B7 High | B7 High | P95 đợt B2 lớn nhất |",
        "| continuous | P95 B7 Extreme | B7 Extreme | Thời gian xả hàng B7 Extreme |", "",
        "Tài nguyên B7 chia đều giữa giây CPU/tin và RAM trung bình. Các bối cảnh thay đại lượng đại diện "
        "cho cùng tiêu chí. Điểm không bao gồm độ phức tạp vận hành. Cần xem xét điều này và độ dao động "
        "giữa hai lượt trước khi quyết định.", "",
    ]
    if ranked:
        text.extend(["| Bối cảnh | Engine | Điểm | Hạng |", "|---|---|---:|---:|"])
        for row in ranked:
            text.append(f"| {row['context']} | {row['engine']} | {fmt(row['score'])} | {row['rank']} |")
    else:
        text.append("Chưa có ít nhất hai cấu hình đủ điều kiện xếp hạng.")
    text.extend(["", "## Biểu đồ", ""])
    for idx in range(1, 16):
        if idx in outputs:
            name = outputs[idx]
            text.append(f"- [{name}](figures/{name}.png) · [SVG](figures/{name}.svg)")
        else:
            text.append(f"- {idx:02d} chưa đủ bằng chứng đo.")
    (folder / "analysis.md").write_text("\n".join(text) + "\n", encoding="utf-8")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--official", type=Path, default=ROOT / "results/official")
    parser.add_argument("--extension", type=Path, default=ROOT / "results/extension")
    parser.add_argument("--out", type=Path, default=ROOT / "reports/extension")
    args = parser.parse_args()
    report(read(args.official), extension(args.extension), args.out)
