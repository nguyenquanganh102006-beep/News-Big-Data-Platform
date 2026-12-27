"""Read-only benchmark inputs, reproducible pilot selection and offline A2 reports."""
import argparse
from collections import defaultdict
import csv
import json
from pathlib import Path
from statistics import mean, median

from phase3.analysis import COLORS, INK, describe, messages, number, percentile, values, write_csv
from phase3.v2.report import EXTRAS, PREFERENCE, WEIGHTS, fmt, select, valid
from .plans import HERE, GRIDS, ENGINES, config, suite
from .progress import DEST, identity, passed, plan

STAGES = ("latency", "queue", "processing", "normalize", "identity", "journal", "filter",
          "extract", "retrieve", "score", "gold", "silver", "commit", "recovery")
FAMILIES = ("Tính đúng", "Nhịp crawl", "Tin dồn", "Tốc độ ngắn", "Lịch sử", "Phục hồi",
            "Chờ tin", "Tải liên tục")
CRITERIA = ("latency", "resources", "fault", "state", "burst", "throughput", "simplicity")


def load():
    rows = []
    for path in sorted((HERE / "results").glob("*/*.json")):
        r = json.loads(path.read_bytes())
        if isinstance(r, dict) and r.get("engine") in ENGINES and "status" in r:
            r.update(mode=path.parent.name, filename=path.name, artifact_bytes=path.stat().st_size)
            rows.append(r)
    return rows


def freeze(rows):
    chosen = {}
    for e in ENGINES:
        part = select(rows, engine=e, mode="pilot")
        options = [config(e, i) for i in range(len(GRIDS[e]))]
        if any(not select(part, config=cfg) for cfg in options):
            return {}
        candidates = [r for r in part if passed(r) and r["config"] in options
                      and all(number(r.get(k)) for k in PREFERENCE)]
        if not candidates:
            return {}
        chosen[e] = min(candidates, key=lambda r: tuple(r[k] for k in PREFERENCE)
                        + (options.index(r["config"]),))
    if len({r["dataset_hash"] for r in chosen.values()}) != 1:
        raise ValueError("Pilot dataset differs between engines")
    selected = {e: r["config"] for e, r in chosen.items()}
    path = HERE / "frozen.json"
    if path.exists():
        if json.loads(path.read_bytes()) != selected:
            raise ValueError("Pilot history conflicts with the configuration lock")
    else:
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps(selected, indent=2)+"\n", encoding="utf8")
        tmp.rename(path)
    return chosen


def gate(rows, chosen):
    if len(chosen) != len(ENGINES):
        return False
    configs = {e: r["config"] for e, r in chosen.items()}
    for mode, label in (("edges", "cross"), ("recovery", "before"), ("recovery", "after")):
        hashes = set()
        for e in ENGINES:
            part = select(rows, mode=mode, scenario=label, engine=e, config=configs[e])
            checked = [r for r in part if passed(r) and r.get("offset_correct") and r.get("dataset_hash") and
                       (mode != "recovery" or (r.get("recovery_time") or 0) > 0)]
            if not checked:
                return False
            hashes.update(r["dataset_hash"] for r in checked)
        if len(hashes) != 1:
            raise ValueError(f"Different input datasets on {mode}/{label}")
    marker = HERE / "gate.json"
    expected = {"config": configs, "passed": True}
    if marker.exists():
        if json.loads(marker.read_bytes()) != expected:
            raise ValueError("Conflicting gate.json")
    else:
        temp = marker.with_suffix(".tmp")
        temp.write_text(json.dumps(expected, indent=2)+"\n", encoding="utf8")
        temp.rename(marker)
    return True


def estimates(chosen, plans):
    result = []
    for e, r in chosen.items():
        observed = r["duration"]
        rate = r["input_message_count"]/observed
        fixed = max(0., r["total_seconds"]-observed)
        for p in plans:
            family, n = p["benchmark_id"], p["count"]
            reps = 3 if family == "B0" else 2
            release = max(sum(p.get("delays") or []), p.get("duration") or 0,
                          (n-1)/p["rate"] if n and p.get("rate") else 0)
            fault = p["scenario"] if family == "B5" else ""
            restart = r["startup_time"] if fault.startswith(("F1", "F2")) else 0
            pause = 5 if fault in ("F5", "F6") else 0
            startup = fixed + p["history"]/1000 + restart + pause
            result.append(dict(engine=e, benchmark=family, scenario=p["scenario"], repeats=reps,
                               articles=n*reps, release_s=reps*release,
                               estimated_s=reps*(startup+max(release, n/rate)),
                               slow_s=reps*(startup+max(release, 2*n/rate))))
    if sum(r["repeats"] for r in result) != 265:
        raise ValueError("Expected 265 official attempts")
    write_csv(DEST/"estimates.csv", result)
    seconds, slow, total = [sum(x[k] for x in result) for k in ("estimated_s", "slow_s", "articles")]
    note = (f"265 lượt, {total:,} tin. Dự kiến {fmt(seconds/3600)} giờ. Nếu tốc độ xử lý giảm một nửa, "
            f"mô hình cho {fmt(slow/3600)} giờ.")
    print(note)
    return [note, "", "Lấy thời gian cố định của pilot sau khi trừ phần xử lý rồi cộng phần lớn hơn giữa "
            "lịch phát và số tin chia tốc độ hoàn tất pilot. Dự phòng 1 giây mỗi 1.000 bài lịch sử, "
            "thêm thời gian khởi động khi thử dừng tiến trình và 5 giây khi ngắt dịch vụ. "
            "Đây là dự toán từ pilot ngắn, chưa tính chi phí thử lại. [Chi tiết dự toán](estimates.csv)", ""]


def pilot_report(rows, chosen, plans):
    text = [
        "# Pilot A2 Streaming · Phase 3 V2", "",
        "Giới hạn 8 CPU và 5 GiB. Mỗi cấu hình dùng một lượt pilot riêng với cùng tập bài. Chỉ xét lượt đúng "
        "và có đủ số đo. Ưu tiên lần lượt ít tin chờ khi dừng, P95 thấp, ít giây CPU/tin và RAM đỉnh thấp. "
        "Nếu đồng hạng thì chọn phương án đầu trong lưới. Dấu ★ chỉ cấu hình được chọn.", "",
        "| Engine · lượt | Partition | Worker | Lô | Trạng thái | Chờ | P95 ms | CPU s/tin | RAM đỉnh MiB | Khởi động s |",
        "|---|---:|---:|---:|---|---:|---:|---:|---:|---:|",
    ]
    for r in select(rows, mode="pilot"):
        cfg, e = r["config"], r["engine"]
        star = " ★" if chosen.get(e) is r else ""
        text.append(f"| [{e} · {r['repeat_id']}{star}](../results/pilot/{r['filename']}) | "
                    f"{cfg['partitions']} | {cfg['workers']} | {cfg['batch']} | {r['status']} | "
                    f"{fmt(r.get('lag_at_stop'), 0)} | {fmt(r.get('latency_p95'))} | "
                    f"{fmt(r.get('cpu_per_article'), 3)} | {fmt(r.get('ram_peak'))} | {fmt(r.get('startup_time'))} |")
    if chosen:
        text.extend(["", "[Cấu hình khóa từ pilot](../frozen.json). Trước khi đo chính thức phải kiểm tra tính đúng "
                     "và phục hồi của cả năm engine.", "", *estimates(chosen, plans)])
    else:
        text.extend(["", "Chưa đủ kết quả để khóa cấu hình cho cả năm engine.", ""])
    text += ["## Các lượt kiểm tra ngoài bộ chính thức", "",
             "| Engine | Nhóm | Kịch bản | Trạng thái | Đúng | Thiếu | Trùng | Phục hồi s |",
             "|---|---|---|---|---|---:|---:|---:|"]
    for r in rows:
        if r["mode"] not in ("pilot", "official"):
            text.append(f"| [{r['engine']}](../results/{r['mode']}/{r['filename']}) | {r['mode']} | {r['scenario']} | "
                        f"{r['status']} | {r.get('correctness_status', '—')} | {fmt(r.get('missing_count'), 0)} | "
                        f"{fmt(r.get('duplicate_count'), 0)} | {fmt(r.get('recovery_time'))} |")
    (DEST/"pilot.md").write_text("\n".join(text)+"\n", encoding="utf8")


def tables(rows):
    raw, summary, timeline = [], [], []
    groups = defaultdict(list)
    for r in rows:
        item = {k: v for k, v in r.items() if not isinstance(v, (dict, list))}
        item["config"] = json.dumps(r.get("config"), sort_keys=True)
        raw.append(item)
        groups[r["mode"], r["engine"], r["benchmark_id"], r["scenario"], item["config"]].append(r)
        for name in ("intervals", "drain_intervals"):
            for point in r.get(name) or []:
                timeline.append(dict(run_id=r["run_id"], period=name, **point))
    for (mode, engine, b, label, cfg), part in groups.items():
        good = [r for r in part if passed(r)]
        header = dict(mode=mode, engine=engine, benchmark=b, scenario=label, config=cfg,
                      attempts=len(part), passed=len(good), failed=len(part)-len(good))
        keys = {k for r in good for k, v in r.items() if number(v)} | {"output_throughput"}
        for k in sorted(keys - {"repeat_id", "started_at", "finished_at", "random_seed"}):
            summary.append(dict(**header, scope="run", metric=k, **describe(values(good, k))))
        for k in (*STAGES, "candidates", "active_l2"):
            summary.append(dict(**header, scope="message", metric=k, **describe(messages(good, k))))
    for name, records in (("runs", raw), ("summary", summary), ("intervals", timeline)):
        write_csv(DEST/(name+".csv"), records)


def infrastructure(rows, source):
    if not source.exists():
        return []
    snapshots = defaultdict(list)
    with source.open(encoding="utf-8-sig", newline="") as f:
        for point in csv.DictReader(f):
            if point["status"] == "ok":
                snapshots[int(point["epoch_ms"])/1000, point["service"]].append(point)
    points = []
    for (t, service), group in sorted(snapshots.items()):
        if len(group) != (4 if service == "hdfs" else 1):
            continue
        for r in rows:
            start, length = r.get("started_at"), r.get("total_seconds")
            if number(start) and number(length) and start <= t <= start + length:
                points.append(dict(run_id=r["run_id"], mode=r["mode"], engine=r["engine"], service=service,
                                   timestamp_utc=group[0]["timestamp_utc"], cores=sum(
                                       float(x["cpu_pct_one_core"]) for x in group)/100,
                                   ram_mib=sum(int(x["memory_bytes"]) for x in group)/2**20))
                break
    if points:
        write_csv(DEST/"infrastructure.csv", points)
    return points


def central(rows, key):
    data = values(rows, key)
    return mean(data) if data and len(data) == len(rows) else None


def official(rows, expected, chosen):
    accepted, outcomes = {}, []
    attempts = defaultdict(list)
    for r in select(rows, mode="official"):
        attempts[identity(r)].append(r)
    for key, p in expected.items():
        e, family, label, repeat = key
        part = attempts[key]
        done = [r for r in part if passed(r)]
        status = part[-1]["status"] if part else "not_run"
        if len(done) == 1:
            r = done[0]
            if (r.get("config") == chosen.get(e, {}).get("config")
                    and r.get("input_message_count") == p["count"]
                    and r.get("historical_article_count") == p["history"]
                    and r.get("producer_ok") is not False
                    and r.get("dataset_hash")):
                accepted[key] = r
                status = "pass"
            else:
                status = "invalid"
        elif done:
            status = "repeated"
        outcomes.append(dict(engine=e, benchmark=family, scenario=label, repeat=repeat, status=status,
                             attempts=len(part), failed=len(part)-len(done)))
    # Agreement of Kafka input hashes is independent of comparisons against A2.
    for item in outcomes:
        key = (item["engine"], item["benchmark"], item["scenario"], item["repeat"])
        r = accepted.get(key)
        ref = accepted.get(("S0", *key[1:]))
        if r and ref and r["dataset_hash"] != ref["dataset_hash"]:
            item["status"] = "dataset_mismatch"
            del accepted[key]
    write_csv(DEST/"checks.csv", outcomes)
    return list(accepted.values())


def group_summary(rows):
    groups = defaultdict(list)
    for r in rows:
        groups[r["engine"], r["benchmark_id"], r["scenario"]].append(r)
    out = []
    for (engine, b, label), group in sorted(groups.items()):
        group.sort(key=lambda r: r["repeat_id"])
        summary = dict(engine=engine, benchmark=b, scenario=label, n=len(group),
                       history=group[0].get("historical_article_count"),
                       inputs=group[0].get("input_message_count"), offered=group[0].get("offered_rate"))
        for field in ("achieved_input_rate", "output_throughput", "measurement_throughput", "overall_throughput",
                      "duration", "lag_peak", "lag_growth", "lag_at_stop", "backlog_drain_time", "recovery_time",
                      "restart_time", "catchup_time", "cpu_cores", "cpu_per_article", "ram_avg",
                      "ram_peak", "startup_time", "state_init_seconds", "state_bytes", "historical_event_count",
                      "active_identities", "active_l2", "throttled_us", "oom", "swap_bytes"):
            summary[field] = central(group, field)
        for p in (50, 95, 99):
            summary[f"p{p}"] = percentile(messages(group, "latency"), p)
        for field in STAGES:
            summary[f"{field}_ms"] = percentile(messages(group, field), 50)
        for field in ("candidates", "active_l2"):
            observed = messages(group, field)
            summary[field + "_avg"] = mean(observed) if observed else None
        summary["classification"] = " / ".join(str(r.get("classification") or "—") for r in group)
        if b == "B3":
            summary["classification"] = " / ".join(
                ("Stable" if r["sustainable"] else "Unstable") if isinstance(r.get("sustainable"), bool)
                else str(r.get("classification") or "—") for r in group)
        for key in sorted({k for r in group for k, v in (r.get("history_stats") or {}).items() if number(v)}):
            summary["history_" + key] = central([r.get("history_stats") or {} for r in group], key)
        out.append(summary)
    return out


def scores(rows):
    metrics = []
    for e in ENGINES:
        data = select(rows, engine=e)
        if len(data) != 53:
            continue
        trace = select(data, benchmark_id="B1", scenario="trace")
        low, high = [select(data, benchmark_id="B4", historical_article_count=n) for n in (50, 20000)]
        burst = select(data, benchmark_id="B2", input_message_count=100)
        fault = [r for r in select(data, benchmark_id="B5") if r["scenario"] not in ("F3", "F4")]
        sustained = select(data, benchmark_id="B7")
        if any(r.get("classification") not in ("Stable", "Saturated", "Backlogged") for r in sustained):
            continue
        rates = [rate for rate in (1, 5, 10) if len(select(sustained, offered_rate=rate, classification="Stable")) == 2]
        ratio = [percentile(messages(group, "latency"), 95) for group in (high, low)]
        recovery = values(fault, "recovery_time")
        record = dict(latency=percentile(messages(trace, "latency"), 95), cpu=central(trace, "cpu_per_article"),
                      ram=central(select(data, benchmark_id="B6"), "ram_avg"),
                      state=ratio[0]/ratio[1] if all(ratio) else None, fault=median(recovery) if len(recovery) == 12 else None,
                      burst=percentile(messages(burst, "latency"), 95), throughput=10*max(rates, default=0),
                      simplicity=100-20*len(EXTRAS[e]))
        if all(number(v) for v in record.values()):
            metrics.append(dict(engine=e, **record))
    ranked = []
    if len(metrics) > 1:
        for item in metrics:
            norm = {}
            for k in ("latency", "cpu", "ram", "state", "burst", "fault"):
                vals = values(metrics, k)
                lo, hi = min(vals), max(vals)
                norm[k] = 100*(hi-item[k])/(hi-lo) if lo != hi else 100
            norm.update(resources=mean((norm["cpu"], norm["ram"])), throughput=item["throughput"],
                        simplicity=item["simplicity"])
            for view, weights in WEIGHTS.items():
                score = sum(w*norm[k] for k, w in zip(CRITERIA, weights, strict=True))/100
                ranked.append(dict(view=view, engine=item["engine"], score=score, **norm))
        ranked.sort(key=lambda r: (r["view"], -r["score"]))
        write_csv(DEST/"scoring.csv", ranked)
        write_csv(DEST/"criteria.csv", metrics)
    return ranked


def compare_v1(summary):
    legacy = []
    for session in ("official", "extension"):
        for path in (HERE.parents[1]/"results"/session).glob("*.json"):
            r = json.loads(path.read_bytes())
            if not valid(r) or r["benchmark_id"] == "B0":
                continue
            r.update(cpu_cores=r["cpu_avg"]*.04 if number(r.get("cpu_avg")) else None,
                     lag_peak=r.get("lag_peak", r.get("consumer_lag_peak")))
            for m in r.get("messages") or []:
                for src, dst in [("candidate", "retrieve"), ("l2", "score"), ("update", "gold"), ("write", "silver")]:
                    m[dst] = m.get(src)
            legacy.append(r)
    out = []
    for version, groups in [("V1", group_summary(legacy)), ("V2", summary)]:
        for g in groups:
            if g["benchmark"] != "B0":
                out.append(dict(version=version, cpu_quota=4 if version == "V1" else 8, **g))
    out.sort(key=lambda r: (r["engine"], r["benchmark"], r["history"], r["inputs"], r["scenario"], r["version"]))
    write_csv(DEST/"comparison.csv", out)
    return out


def charts(rows, summary):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.ticker import MaxNLocator
    folder = DEST/"figures"
    folder.mkdir(exist_ok=True)
    plots = {}

    def draw(name, title, note, unit, series, ticks=None, xlabel=""):
        fig, ax = plt.subplots(figsize=(12, 6.2))
        fig.subplots_adjust(left=.1, bottom=.22, right=.965, top=.745)
        fig.text(.05, .925, "STREAMING A2    /    V2      •      8 CPU    /    5 GiB", color="#007866",
                 weight="bold", fontsize=10)
        fig.text(.05, .82, title, weight="bold", fontsize=19, color=INK)
        fig.text(.05, .05, note, fontsize=10, color="#426279")
        for engine in ENGINES:
            points = series(engine)
            if not any(number(y) for _, y in points):
                continue
            x, y = zip(*points)
            if name == "ecdf":
                ax.step(x, y, color=COLORS[engine], label=engine, where="post")
            else:
                ax.plot(x, y, lw=1.7, marker="o", color=COLORS[engine], label=engine)
        if ax.has_data():
            ax.grid(axis="y", color="#dce8ef")
            ax.spines[:].set_visible(False)
            ax.tick_params(length=0, pad=7, colors=INK)
            ax.set_ylabel(unit, color=INK)
            ax.set_xlabel(xlabel, labelpad=9, color=INK)
            ax.set_ylim(bottom=0)
            ax.yaxis.set_major_locator(MaxNLocator(nbins=6))
            if ticks:
                ax.set_xticks(range(len(ticks)), ticks)
            fig.legend(loc="upper right", bbox_to_anchor=(.97, .985), frameon=False, ncol=5)
            fig.savefig(folder/(name+".png"), dpi=145)
            plots[name] = title
        plt.close(fig)

    def distribution(engine):
        sample = sorted(messages(select(rows, engine=engine, benchmark_id="B1", scenario="trace"), "latency"))
        return [(v, i*100/len(sample)) for i, v in enumerate(sample, 1)]

    draw("ecdf", "B1 · Phân phối độ trễ từ lúc gửi tới ghi bền vững",
         "Trace gốc. Tỷ lệ tích lũy tính trên từng tin của các lượt đã qua kiểm tra.", "% tích lũy",
         distribution, xlabel="Độ trễ (ms)")
    for b, key, sort, caption, unit in [
            ("B2", "p95", "inputs", "P95 độ trễ khi dồn tin", "ms"),
            ("B3", "output_throughput", "offered", "Tốc độ đầu ra ở các lượt ngắn", "Tin/giây"),
            ("B4", "p95", "history", "P95 độ trễ theo lượng lịch sử", "ms"),
            ("B4", "active_l2_avg", "history", "Số sự kiện L2 hoạt động", "Sự kiện"),
            ("B4", "retrieve_ms", "history", "Thời gian truy xuất ứng viên", "ms"),
            ("B5", "recovery_time", "scenario", "Phục hồi tới lần ghi mới", "Giây"),
            ("B7", "measurement_throughput", "offered", "Tốc độ ghi trong 120 giây", "Tin/giây"),
            ("B7", "ram_peak", "offered", "Bộ nhớ đỉnh trong lượt tải liên tục", "MiB"),
            ("B7", "cpu_per_article", "offered", "Chi phí CPU cho mỗi tin", "Giây CPU/tin"),
            ("B7", "backlog_drain_time", "offered", "Thời gian xả hàng sau khi dừng gửi", "Giây")]:
        items = [r for r in summary if r["benchmark"] == b and r["n"] == 2 and number(r.get(key))]
        labels = sorted({r[sort] for r in items})
        lookup = {(r["engine"], r[sort]): r[key] for r in items}
        axis = dict(history="Bài lịch sử", offered="Tốc độ đặt (tin/s)", inputs="Cỡ đợt (tin)",
                    scenario="Tình huống lỗi")[sort]
        draw(f"{b}_{key}", b+" · "+caption,
             "Hai lượt đạt mỗi điểm. Phân vị theo tin, tài nguyên và thời gian phục hồi trung bình theo lượt. Trục ngang cách đều.",
             unit, lambda e: [(i, lookup.get((e, v))) for i, v in enumerate(labels)],
             [str(v) if isinstance(v, str) else f"{v:g}" for v in labels], xlabel=axis)
    return plots


def analysis(rows, summary, comparison, ranked, infra, plots):
    text = [
        "# Đối chiếu Streaming A2 · V2", "",
        f"**Đạt {len(rows)}/265 lượt chính thức.** Pilot, kiểm tra biên, phục hồi thử và lần thử lỗi được tách riêng. "
        "Chỉ sử dụng lượt đúng, đúng cấu hình khóa và có đủ số liệu cho phép tính. Dấu — là chưa có số đo. "
        "P95 tính trên từng tin của cùng kịch bản. P99 chỉ báo cáo từ 100 mẫu.", "",
        "[Theo lượt](runs.csv) · [Kiểm tra](checks.csv) · [Tổng hợp](summary.csv) · "
        "[Theo tải](benchmarks.csv) · [Đối chiếu V1](comparison.csv)", "",
        "## Kết quả theo nhóm", "",
    ]
    for i, title in enumerate(FAMILIES):
        b = f"B{i}"
        items = select(summary, benchmark=b)
        text.extend([f"### {b} · {title}", ""])
        if not items:
            text.extend(["Chưa có lượt đạt.", ""])
            continue
        fields = [
            ("inputs", "Tin/lượt"), ("output_throughput", "Tin/s"), ("p95", "P95 ms"),
            ("cpu_cores", "Lõi TB"), ("ram_peak", "Đỉnh MiB"),
        ]
        fields += {
            "B1": [("p50", "P50 ms"), ("p99", "P99 ms"), ("queue_ms", "Chờ P50 ms")],
            "B2": [("duration", "Tổng s"), ("lag_peak", "Chờ đỉnh"), ("backlog_drain_time", "Xả s")],
            "B3": [("achieved_input_rate", "Gửi/s"), ("lag_peak", "Chờ đỉnh"), ("classification", "Từng lượt")],
            "B4": [("active_l2_avg", "L2 hoạt động"), ("candidates_avg", "Ứng viên"), ("score_ms", "L2 P50 ms")],
            "B5": [("recovery_time", "Phục hồi s"), ("restart_time", "Khởi động lại s")],
            "B6": [("ram_avg", "RAM TB MiB"), ("startup_time", "Khởi động s")],
            "B7": [("measurement_throughput", "Ghi trong 120 s (tin/s)"), ("lag_at_stop", "Chờ lúc dừng"),
                   ("backlog_drain_time", "Xả s"), ("classification", "Từng lượt")],
        }.get(b, [])
        text.extend(["| Tải | Engine | Lượt | " + " | ".join(c for _, c in fields) + " |",
                     "|---|---|---:|" + "---:|"*len(fields)])
        for item in sorted(items, key=lambda x: (x["scenario"], x["engine"])):
            cells = [str(item[k]) if k == "classification" else fmt(item.get(k)) for k, _ in fields]
            text.append(f"| {item['scenario']} | {item['engine']} | {item['n']} | " + " | ".join(cells)+" |")
        text.append("")
        for key, caption in plots.items():
            if key.startswith(b+"_") or (key == "ecdf" and b == "B1"):
                text.extend([f"![{caption}](figures/{key}.png)", ""])
    text += ["## Thời gian công đoạn", "",
             "Trung vị theo tin, đơn vị ms. Chỉ tính tin có số đo. Các bước có thể chạy đồng thời. "
             "Tổng trung vị không đại diện cho độ trễ đầu cuối.", "",
             "| Tải | Engine | " + " | ".join(STAGES[1:]) + " |", "|---|---|" + "---:|"*(len(STAGES)-1)]
    for r in summary:
        if (r["benchmark"], r["scenario"]) in (("B1", "trace"), ("B7", "Extreme")):
            text.append(f"| {r['scenario']} | {r['engine']} | "
                        + " | ".join(fmt(r[k+"_ms"], 3) for k in STAGES[1:]) + " |")
    text += ["", "## So với V1", "", "V2 bỏ khử trùng nội dung trực tuyến, tăng giới hạn từ 4 lên 8 lõi và "
             "thay cách thực thi từng engine. Không thể quy toàn bộ thay đổi cho một yếu tố. So sánh mô tả theo "
             "nhóm tải, không dùng kết quả V1 làm chuẩn đúng nghiệp vụ. "
             "V1 còn thiếu một số lượt tải liên tục. [CSV](comparison.csv) ghi số lượt và các chỉ số từng nhóm.", "",
             "| Engine | Phiên bản | Lượt trace | Tin/s | P95 ms | Lõi TB | RAM đỉnh MiB |",
             "|---|---|---:|---:|---:|---:|---:|"]
    for r in select(comparison, benchmark="B1", scenario="trace"):
        text.append(f"| {r['engine']} | {r['version']} | {r['n']} | {fmt(r['output_throughput'])} | "
                    f"{fmt(r['p95'])} | {fmt(r['cpu_cores'])} | {fmt(r['ram_peak'])} |")
    text.extend(["", "## Dịch vụ dùng chung", "",
                 "Đo độc lập bằng Docker stats trong thời gian các lượt chính thức. Mỗi mẫu HDFS cần đủ NameNode "
                 "và ba DataNode. Không cộng các dịch vụ này vào tài nguyên của engine.", ""])
    if infra:
        text.extend(["[Mẫu](infrastructure.csv)", "", "| Dịch vụ | Mẫu | Lõi TB | RAM TB MiB | RAM đỉnh MiB |",
                     "|---|---:|---:|---:|---:|"])
        for service in ("kafka", "hdfs"):
            group = select(infra, service=service)
            if group:
                text.append(f"| {service} | {len(group)} | {fmt(central(group,'cores'))} | "
                            f"{fmt(central(group,'ram_mib'))} | {fmt(max(values(group,'ram_mib')))} |")
    else:
        text.append("Chưa có mẫu hạ tầng trùng khoảng chạy.")
    text.extend(["", "## Độ nhạy lựa chọn", "",
                 "Đủ 53 lượt mỗi engine mới xét điểm. Chi phí thấp được điểm cao theo min–max, bằng nhau nhận "
                 "100. Các tiêu chí gồm P95 trace, trung bình điểm CPU giây/tin trace và RAM rỗi, trung vị "
                 "thời gian phục hồi, tỷ lệ P95 lịch sử 20.000/50, P95 đợt 100 tin, mức B7 Stable cao nhất cả "
                 "hai lượt chia cho 10 và độ đơn giản. B3 là thử ngắn, không tính lại vào điểm. "
                 "Điểm đơn giản giảm 20 trên 100 cho mỗi phụ thuộc ngoài pipeline cơ sở. "
                 "Không suy rộng khả năng duy trì sau 120 giây hoặc lên cụm nhiều máy.", "",
                 "| Góc nhìn | " + " | ".join(CRITERIA) + " |", "|---|"+"---:|"*len(CRITERIA)])
    for k, w in WEIGHTS.items():
        text.append(f"| {k} | " + " | ".join(map(str, w)) + " |")
    if ranked:
        text.extend(["", "[Đầu vào](criteria.csv) · [Điểm](scoring.csv)", "",
                     "| Góc nhìn | Engine | Tổng |", "|---|---|---:|"])
        for r in ranked:
            text.append(f"| {r['view']} | {r['engine']} | {fmt(r['score'])} |")
        text.extend(["", "Các cấu hình dẫn đầu theo từng tiêu chí, kể cả đồng hạng", ""])
        current = select(ranked, view="current")
        for k in CRITERIA:
            top = max(values(current, k))
            winners = ", ".join(r["engine"] for r in current if r[k] == top)
            text.append(f"- {k} · {winners}")
    else:
        text.extend(["", "Chưa có ít nhất hai cấu hình đủ số liệu để so sánh điểm."])
    (DEST/"analysis.md").write_text("\n".join(text)+"\n", encoding="utf8")


def report(edges, source):
    rows = load()
    if not rows:
        raise ValueError("No V2 A2 attempts")
    DEST.mkdir(exist_ok=True, parents=True)
    plans = list(suite("official", edge_count=edges))
    chosen = freeze(rows)
    pilot_report(rows, chosen, plans)
    print("Correctness gate:", gate(rows, chosen))
    tables(rows)
    verified = official(rows, plan(edges), chosen)
    if not verified:
        return
    summary = group_summary(verified)
    write_csv(DEST/"benchmarks.csv", summary)
    infra = infrastructure(select(rows, mode="official"), source)
    analysis(verified, summary, compare_v1(summary), scores(verified), infra, charts(verified, summary))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--edges", type=int, default=16)
    parser.add_argument("--infra", type=Path, default=HERE.parents[2]/"data_artifacts/v2infra.csv")
    args = parser.parse_args()
    report(args.edges, args.infra)
