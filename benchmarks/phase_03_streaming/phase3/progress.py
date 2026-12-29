"""Render an atomic, read-only snapshot of the official measurement ledger."""
import argparse
from collections import Counter
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import time

from phase3.scenarios import scenarios
from phase3.extension_plan import schedule
from functools import lru_cache

ROOT = Path(__file__).resolve().parent
TZ = timezone(timedelta(hours=7))
ENGINES = ("S0", "S1", "S2", "S3", "S4")
NAMES = ["Python tuần tự", "Python đa tiến trình", "Quix Streams", "Spark", "Flink"]
FAMILIES = ["Tính đúng", "Nhịp crawl", "Gửi dồn", "Tăng tốc độ", "Lịch sử", "Phục hồi", "Tài nguyên", "Tải 120 giây"]


def original_plan():
    return {(engine, p["benchmark_id"], p["scenario"], repeat): len(p["indices"])
            for engine in ENGINES for p in scenarios("full",31)
            for repeat in range(1,4 if p["benchmark_id"]=="B0" else 3)}


def plan():
    return {**original_plan(), **{(e,p["benchmark_id"],p["scenario"],i):p["count"]
                                  for p,e,i in schedule()}}


@lru_cache(None)
def entry(path):
    r = json.loads(path.read_bytes())
    return {k:r.get(k) for k in ("engine","benchmark_id","scenario","repeat_id","mode",
             "status","correctness_status","run_id","started_at","finished_at")}


def render(log, active):
    expected = plan()
    done, failed, latest = {}, [], []
    base = original_plan()
    times = {}
    files = [p for folder in ("official","extension") for p in (ROOT/"results"/folder).glob("*.json")]
    for f in sorted(files,key=lambda p:p.stat().st_mtime):
        r = entry(f)
        key = tuple(r[k] for k in ("engine","benchmark_id","scenario","repeat_id"))
        if r["mode"] not in ("full","extension") or key not in expected:
            continue
        stamp = datetime.fromtimestamp(f.stat().st_mtime,TZ)
        if r["status"]=="completed" and r["correctness_status"]=="pass":
            done[key] = stamp
            if r.get("finished_at"):
                times.setdefault(key[2],[]).append(r["finished_at"]-r["started_at"])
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
    initial = sum(k in base for k in done)
    lines += [f"Bộ gốc **{initial}/215** · B4 mở rộng **{sum(k not in base and k[1]=='B4' for k in done)}/20** · "
              f"B7 **{sum(k[1]=='B7' for k in done)}/30**.", ""]
    other = [stamp for key,stamp in done.items() if key in base and key[1]!="B0"]
    if active and len(other)>=20 and initial<len(base):
        seconds = (max(other)-min(other)).total_seconds()/(len(other)-1)*(len(base)-initial)
        eta = now+timedelta(seconds=seconds)
        lines += [f"Dự kiến xong riêng 215 lượt gốc khoảng **{eta:%H:%M ngày %d/%m}**. "
                  "Ước tính theo nhịp hoàn tất B1–B6, có thể thay đổi khi khởi động lại JVM hoặc thử lại.", ""]
    if n<total:
        estimate = 0
        for key in expected.keys()-done.keys()-base.keys():
            seen = times.get(key[2])
            estimate += sum(seen)/len(seen) if seen else {"Normal":175,"High":720,"Extreme":1400}.get(key[2],65)
        lines += [f"Phần mở rộng còn khoảng {estimate/60:.0f} phút đo, chưa tính dựng state, thử tích hợp, "
                  "chẩn đoán và chạy lại. Ước lượng từng kịch bản dùng thời gian đã đo nếu có.", ""]
    lines += ["## Lượt đạt theo công nghệ", "",
              "| Engine | B0 | B1 | B2 | B3 | B4 | B5 | B6 | B7 | Tổng |",
              "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for engine,name in [*zip(ENGINES,NAMES),(None,"Tổng")]:
        def counts(keys):
            return Counter(k[1] for k in keys if not engine or k[0]==engine)
        a,b = counts(done), counts(expected)
        cells = [f"{a[f]}/{b[f]}" for f in sorted(b)]
        lines.append("| " + " | ".join([((engine+" ") if engine else "")+name, *cells,
                                          f"{sum(a.values())}/{sum(b.values())}"]) + " |")
    lines += ["", "B0 giữ ba lượt đã hoàn tất. B1–B7 chạy hai lượt cho mỗi kịch bản trên mỗi engine. "
              "Không tính pilot, làm nóng hoặc lần thử lỗi vào số lượt đạt.", "",
              " · ".join(f"B{i} {name}" for i,name in enumerate(FAMILIES)), "",
              "## Năm lượt vừa ghi nhận", "", "| Giờ | Engine | Nhóm | Kịch bản | Lần | Kết quả |",
              "|---|---|---|---|---:|---|"]
    for stamp,(e,b,s,i),result in latest[:-6:-1]:
        lines.append(f"| {stamp:%H:%M:%S} | {e} | {b} | {s} | {i} | {result} |")
    if failed:
        lines += ["","## Các lần thử lỗi",""] + [f"- `{uid}` · {s}" for uid,s in failed]
    lines += ["","[Kết quả gốc](../results/official/) · [Mở rộng](../results/extension/) · [Phương pháp đo](../README.md)", "",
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
