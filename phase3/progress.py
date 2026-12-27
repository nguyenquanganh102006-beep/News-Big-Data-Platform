"""Render an atomic, read-only snapshot of the official measurement ledger."""
import argparse
from collections import Counter
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import time

from phase3.scenarios import scenarios

ROOT = Path(__file__).resolve().parent
TZ = timezone(timedelta(hours=7))
ENGINES = ("S0", "S1", "S2", "S3", "S4")
NAMES = ["Python tuần tự", "Python đa tiến trình", "Quix Streams", "Spark", "Flink"]
FAMILIES = ["Tính đúng", "Nhịp crawl", "Gửi dồn", "Tăng tốc độ", "Lịch sử", "Phục hồi", "Tài nguyên"]


def plan():
    return {(engine, p["benchmark_id"], p["scenario"], repeat): len(p["indices"])
            for engine in ENGINES for p in scenarios("full",31)
            for repeat in range(1,4 if p["benchmark_id"]=="B0" else 3)}


def render(log, active):
    expected = plan()
    done, failed, latest = {}, [], []
    for f in sorted((ROOT/"results/official").glob("*.json"),key=lambda p:p.stat().st_mtime):
        r = json.loads(f.read_bytes())
        key = tuple(r[k] for k in ("engine","benchmark_id","scenario","repeat_id"))
        if r["mode"]!="full" or key not in expected:
            continue
        stamp = datetime.fromtimestamp(f.stat().st_mtime,TZ)
        if r["status"]=="completed" and r["correctness_status"]=="pass":
            done[key] = stamp
        else:
            failed.append((r["run_id"], r["status"]))
        latest.append((stamp, key, r["status"]))
    current = ""
    if log and log.exists() and active:
        for line in log.read_text(errors="replace").splitlines():
            if line.startswith("Starting "):
                current = line.split()[1]
            elif current and line.startswith(current+" "):
                current = ""
    total, n = len(expected), len(done)
    status = "Đã đủ lượt đo" if n==total else "Đang chạy" if active else "Chưa đủ lượt đo"
    now = datetime.now(TZ)
    lines = ["# Tiến độ Phase 3 · Streaming", "",
             f"**{status} · {n}/{total} lượt đạt ({100*n/total:.1f}%) · còn {total-n} lượt**", "",
             f"Cập nhật {now:%H:%M:%S ngày %d/%m/%Y} giờ Việt Nam. "
             f"Đã đối chiếu {sum(expected[k] for k in done):,}/{sum(expected.values()):,} tin phát lại. "
             f"Có {len(failed)} lần thử lỗi.", ""]
    if current:
        lines += [f"Đang đo `{current}`.", ""]
    other = [stamp for key,stamp in done.items() if key[1]!="B0"]
    if active and len(other)>=20 and n<total:
        seconds = (max(other)-min(other)).total_seconds()/(len(other)-1)*(total-n)
        eta = now+timedelta(seconds=seconds)
        lines += [f"Dự kiến kết thúc đo khoảng **{eta:%H:%M ngày %d/%m}**. "
                  "Ước tính theo nhịp hoàn tất B1–B6, có thể thay đổi khi khởi động lại JVM hoặc thử lại.", ""]
    lines += ["## Lượt đạt theo công nghệ", "",
              "| Engine | B0 | B1 | B2 | B3 | B4 | B5 | B6 | Tổng |",
              "|---|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for engine,name in [*zip(ENGINES,NAMES),(None,"Tổng")]:
        def counts(keys):
            return Counter(k[1] for k in keys if not engine or k[0]==engine)
        a,b = counts(done), counts(expected)
        cells = [f"{a[f]}/{b[f]}" for f in sorted(b)]
        lines.append("| " + " | ".join([((engine+" ") if engine else "")+name, *cells,
                                          f"{sum(a.values())}/{sum(b.values())}"]) + " |")
    lines += ["", "B0 giữ ba lượt đã hoàn tất. B1–B6 chạy hai lượt cho mỗi kịch bản trên mỗi engine. "
              "Không tính pilot, làm nóng hoặc lần thử lỗi vào số lượt đạt.", "",
              " · ".join(f"B{i} {name}" for i,name in enumerate(FAMILIES)), "",
              "## Năm lượt vừa ghi nhận", "", "| Giờ | Engine | Nhóm | Kịch bản | Lần | Kết quả |",
              "|---|---|---|---|---:|---|"]
    for stamp,(e,b,s,i),result in latest[:-6:-1]:
        lines.append(f"| {stamp:%H:%M:%S} | {e} | {b} | {s} | {i} | {result} |")
    if failed:
        lines += ["","## Các lần thử lỗi",""] + [f"- `{uid}` · {s}" for uid,s in failed]
    lines += ["","[Kết quả thô](../results/official/) · [Phương pháp đo](../README.md)", "",
              "Bản cục bộ cập nhật mỗi 15 giây khi trình theo dõi đang chạy. GitHub hiển thị lần push gần nhất.", ""]
    return "\n".join(lines)


if __name__=="__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--log",type=Path)
    parser.add_argument("--pid",type=int)
    opts = parser.parse_args()
    if opts.pid:
        import psutil
        proc = psutil.Process(opts.pid)
    dest = ROOT/"reports/progress.md"
    while True:
        live = bool(opts.pid and proc.is_running())
        tmp = dest.with_suffix(".tmp")
        tmp.write_text(render(opts.log,live),encoding="utf8")
        tmp.replace(dest)
        if not live:
            break
        time.sleep(15)
