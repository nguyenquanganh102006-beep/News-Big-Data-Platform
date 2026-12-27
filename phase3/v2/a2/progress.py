"""Monitor the isolated A2 run ledger. Never query the active Kafka consumer."""
import argparse
from collections import Counter, defaultdict
import csv
from datetime import datetime, timedelta, timezone
from functools import lru_cache
import json
from pathlib import Path
import re
from statistics import mean
import time

from .plans import ENGINES, HERE, suite

TZ = timezone(timedelta(hours=7))
DEST = HERE / "reports"
COUNTS = (15, 20, 30, 30, 50, 80, 10, 30)


def plan(edges):
    return {(e, p["benchmark_id"], p["scenario"], i): p for p in suite("official", edge_count=edges)
            for e in ENGINES for i in range(1, 4 if p["benchmark_id"] == "B0" else 3)}


def identity(r):
    return tuple(r[key] for key in ("engine", "benchmark_id", "scenario", "repeat_id"))


def passed(r):
    return (r.get("status") == "completed" and r.get("correctness_status") == "pass"
            and r.get("missing_count") == 0 and r.get("duplicate_count") == 0
            and r.get("resource_cpu") == 8 and not r.get("oom"))


@lru_cache(None)
def entry(path, modified):
    row = json.loads(path.read_bytes())
    return {k: v for k, v in row.items() if not isinstance(v, (dict, list))}


def elapsed(seconds):
    h, rem = divmod(max(0, int(seconds)), 3600)
    m, s = divmod(rem, 60)
    return f"{h:02d}:{m:02d}:{s:02d}"


def current(log):
    if not log or not log.exists():
        return ""
    active = ""
    with log.open("rb") as f:
        f.seek(max(0, log.stat().st_size - 512000))
        lines = f.read().replace(b"\0", b"").decode("utf8", errors="replace").splitlines()
    for line in lines:
        if line.startswith("Starting "):
            active = line.split()[1]
        elif active and line.startswith(active + " "):
            active = ""
    return active


def render(edges, log=None, active=False):
    expected = plan(edges)
    done, failed, stats, all_runs = {}, [], defaultdict(list), []
    for p in sorted((HERE / "results/official").glob("*.json")):
        r = entry(p, p.stat().st_mtime_ns)
        if r.get("mode") != "official" or identity(r) not in expected:
            continue
        key = identity(r)
        all_runs.append(r)
        if passed(r):
            done[key] = r
            if r.get("total_seconds"):
                stats[key[:3]].append(r["total_seconds"])
        else:
            failed.append(r)
    remaining = expected.keys() - done.keys()
    estimates = {}
    baseline = DEST / "estimates.csv"
    if baseline.exists():
        for r in csv.DictReader(baseline.read_text(encoding="utf8").splitlines()):
            estimates[r["engine"], r["benchmark"], r["scenario"]] = float(r["estimated_s"])/int(r["repeats"])
    eta = 0
    for key in remaining:
        history = stats.get(key[:3])
        estimate = mean(history) if history else estimates.get(key[:3])
        if estimate is None:
            eta = None
            break
        eta += estimate
    now = datetime.now(TZ)
    status = "Đủ lượt đạt" if not remaining else "Đang chạy" if active else "Chưa đủ lượt"
    lines = ["# Tiến độ Streaming A2 · Phase 3 V2", "",
             f"**{status} · {len(done)}/{len(expected)} lượt · còn {len(remaining)} · {len(failed)} lần thử lỗi**", "",
             f"Cập nhật lúc {now:%H:%M:%S ngày %d/%m/%Y} giờ Việt Nam.", ""]
    if not all_runs:
        for mode,label in (("pilot","Pilot"),("edges","Kiểm tra biên"),("recovery","Phục hồi")):
            runs = [entry(f,f.stat().st_mtime_ns) for f in (HERE/"results"/mode).glob("*.json")]
            lines.extend([f"{label} · {sum(passed(r) for r in runs)}/{len(runs)} lần thử đã ghi đạt yêu cầu.", ""])
        lines.extend(["Chỉ tính vào B0–B7 sau khi kiểm tra cấu hình đã chốt và phục hồi trên cả năm engine.", ""])
    lines += ["Thứ tự ưu tiên sau B0 · B6 → B1 → B2 → B4 → B3 → B5 → B7", ""]
    uid = current(log)
    if uid and not any(r.get("run_id") == uid for r in all_runs):
        lines += [f"{'Đang đo' if active else 'Lượt chưa ghi kết quả'} `{uid}`.", ""]
        for engine, family, scenario, repeat in expected:
            if f"{engine}-{family}-{scenario}-{repeat}-" in uid:
                lines += [f"{engine} · {family} · {scenario} · lần {repeat}.", ""]
                break
    if all_runs:
        start = min(r["started_at"] for r in all_runs)
        stop = max(r["started_at"]+r.get("total_seconds", 0) for r in all_runs)
        wall = now.timestamp() if active and remaining else stop
        lines += [f"Thời gian thực trôi qua {elapsed(wall-start)}, gồm cả gián đoạn. "
                  f"Tổng thời gian các lần thử đã ghi {elapsed(sum(r.get('total_seconds', 0) for r in all_runs))}.", ""]
    if eta and remaining:
        lines += [f"Còn khoảng {elapsed(eta)} nếu chạy liên tục. "
                  "Dùng trung bình lượt đã đo cùng cấu hình và tải, hoặc ước tính pilot khi chưa có lượt tương ứng. "
                  "Tính trọn lượt đang đo, chưa tính thời gian thử lại.", ""]
    lines += ["| Engine | B0 | B1 | B2 | B3 | B4 | B5 | B6 | B7 | Tổng |",
              "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for e in (*ENGINES, None):
        counts = Counter(k[1] for k in done if not e or e == k[0])
        goals = Counter(k[1] for k in expected if not e or e == k[0])
        cells = [f"{counts[b]}/{goals[b]}" for b in sorted(goals)]
        lines.append("| " + " | ".join([e or "Tổng", *cells, f"{sum(counts.values())}/{sum(goals.values())}"])+" |")
    lines += ["", "Không tính lượt pilot, smoke, kiểm tra biên, phục hồi thử hay lượt thử lại trùng khóa.", ""]
    anomalies = [(r["run_id"], k, r[k]) for r in all_runs
                 for k, threshold in (("oom", 0), ("swap_bytes", 0), ("ram_peak", .9*5120),
                                      ("cpu_cores", 7.6), ("throttled_us", 1000000))
                 if (r.get(k) or 0) > threshold]
    lines += ["## Tài nguyên", "",
              f"Có {len(anomalies)} cảnh báo trên các lần thử đã ghi. Ngưỡng gồm OOM, dùng swap, RAM đỉnh trên "
              "90% hạn mức, CPU trung bình trên 7,6 lõi hoặc throttling lũy kế trên một giây.", ""]
    lines += [f"- `{name}` · {k} = {v:.2f}" for name, k, v in anomalies]
    if failed:
        lines += ["", "## Lần thử chưa đạt", ""] + [f"- `{r['run_id']}` · {r['status']}" for r in failed]
    lines += ["", "[Kết quả gốc](../results/official/) · [Pilot](pilot.md)", ""]
    return "\n".join(lines)


def write(edges, log=None, active=False):
    DEST.mkdir(parents=True, exist_ok=True)
    tmp = DEST / "progress.tmp"
    tmp.write_text(render(edges, log, active), encoding="utf8")
    tmp.replace(DEST / "progress.md")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--edges", type=int, default=16)
    parser.add_argument("--log", type=Path)
    parser.add_argument("--pid", type=int)
    args = parser.parse_args()
    proc = None
    if args.pid:
        import psutil
        try:
            proc = psutil.Process(args.pid)
        except psutil.NoSuchProcess:
            pass
    while True:
        live = bool(proc and proc.is_running())
        write(args.edges, args.log, live)
        if not live:
            break
        time.sleep(15)
