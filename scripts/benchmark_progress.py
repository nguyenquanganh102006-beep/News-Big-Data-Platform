"""Read-only observer for benchmark outputs. Writes only docs/benchmark_progress.md."""
import argparse
from collections import Counter, defaultdict
from statistics import median
from math import ceil
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from phase5.plans import PROFILES, Job, suite
from scripts.analytics_progress import phase6_progress

TARGET = ROOT / "docs/benchmark_progress.md"
P3 = ROOT / "phase3/v2/a2/reports"
CHAIN = ROOT / "data_artifacts/phase4/chain/progress.md"
TZ = timezone(timedelta(hours=7))


def read(path):
    return path.read_text(encoding="utf-8-sig") if path.exists() else ""


def records(folder):
    for path in folder.glob("*.json"):
        yield json.loads(path.read_bytes())


def percent(n, total):
    return f"{n}/{total} ({100*n/total:.1f}%)".replace(".", ",")


def gold():
    counts = Counter()
    rows = list(records(ROOT/"phase4/results/gold1/official"))
    ok = False
    if rows:
        from phase4 import chain
        ok = chain.finished(rows)
        keys = {(r["database"],r["dataset"],r["workload"],r["scenario"],r["concurrency"],r["repetition"])
                for r in rows if r["status"]=="passed" and r["correctness"] and not r["error_count"]
                and r["mode"]=="official" and r["isolation"]=="OFFICIAL_ISOLATED"}
        counts.update(k[0] for k in keys)
    return counts, ok


def wall_forecast(samples, locks, now):
    """Sequential official wall time. Normalize data-heavy jobs by measured Q0, not pilot QPS."""
    timings = defaultdict(list)
    q0, completed, first, last = {}, defaultdict(set), {}, {}
    for name, rows in samples.items():
        for mode, row in rows:
            if mode=="correctness" and "job" in row:
                q0[name,row["job"]["size"]] = row["wall_s"]
            if mode!="official":
                continue
            job = Job(**row["job"])
            completed[name].add(job)
            timings[name,job.family,job.case,job.readers].append(row["wall_s"])
            if "timestamp" in row:
                start = datetime.fromisoformat(row["timestamp"]).timestamp()-row.get("prepare_s",0)
                first[name] = min(first.get(name,start),start)
                last[name] = max(last.get(name,0),start+row["wall_s"])

    order = sorted(first,key=first.get)
    gaps = [first[b]-last[a] for a,b in zip(order,order[1:]) if 0<first[b]-last[a]<180]
    overhead = median(gaps) if gaps else 0
    # One median per profile, including repeats with different producer/consumer quotas.
    peers = defaultdict(list)
    for (name,family,case,readers),values in timings.items():
        peers[family,case,readers if case=="scale" else None].append((name,median(values)))

    forecast = {}
    for name,lock in locks.items():
        jobs = [j for j in suite("official",lock["config"]) if j not in completed[name]]
        if not jobs:
            continue
        estimates = []
        for job in jobs:
            same = timings.get((name,job.family,job.case,job.readers))
            if same:
                estimates.append(median(same))
                continue
            comparable = peers[job.family,job.case,job.readers if job.case=="scale" else None]
            if not comparable:
                return None  # No complete reference profile yet.
            values = []
            for peer,seconds in comparable:
                if job.case in ("parallel","scale","saturation","replay"):
                    source = q0.get((peer,job.size))
                    target = q0.get((name,job.size))
                    if source and target:
                        seconds *= target/source
                values.append(seconds)
            estimates.append(median(values))
        forecast[name] = sum(estimates)
        if not completed[name]:
            forecast[name] += overhead
        if order and name==order[-1]:
            elapsed = min(estimates[0],max(0,now.timestamp()-last[name]))
            forecast[name] -= elapsed
            forecast[name] = max(1,forecast[name])
    return forecast


def phase5_eta(stage, active, marker, samples, locks, now):
    """Forecast sequential work. Do not advance a clock while the supervisor is down."""
    title = "**Dự kiến hoàn thành Phase 5**"
    if stage=="Completed":
        return "**Đã hoàn thành Phase 5** " + marker.strftime("lúc %H:%M ngày %d/%m/%Y.")
    if stage=="Stopped":
        return f"{title} · Chưa thể tính. Bộ điều phối đã dừng lúc {marker:%H:%M ngày %d/%m/%Y}."
    if not active or stage!="measure":
        return title + " · Chờ bộ điều phối chạy đo và có dữ liệu mới."
    if not locks:
        return title + " · Chờ cấu hình đầu tiên hoàn thành pilot."

    if len(locks)==len(samples):
        prediction = wall_forecast(samples,locks,now)
        if prediction:
            minutes = ceil(sum(prediction.values())/60)
            finish = now+timedelta(minutes=minutes)
            detail = " · ".join(f"{name} ≈ {value/60:.1f} phút".replace(".", ",")
                                for name,value in prediction.items())
            return (f"{title} · **{finish:%H:%M ngày %d/%m/%Y}** giờ Việt Nam "
                    f"· còn khoảng {minutes} phút nếu chạy liên tục.\n\n{detail}.\n\n"
                    "Dùng trung vị thời gian toàn lượt theo kịch bản và số reader của Q5, "
                    "hiệu chỉnh theo Q0 cùng cỡ dữ liệu, cộng thời gian chuyển cấu hình và trừ phần lượt đang chạy. "
                    "Chưa tính chờ tài nguyên, chạy lại, xuất báo cáo và Phase 6.")
    # Estimate each remaining job from matching repetitions, then from the pilot.
    planned = {}
    history = defaultdict(list)
    startup = []
    launches_seen = defaultdict(list)
    for name, rows in samples.items():
        for mode, row in rows:
            if "timestamp" in row:
                start = datetime.fromisoformat(row["timestamp"]).timestamp()
                key = (name,mode,row["config"]["broker_cpu"])
                launches_seen[key].append((start,start+row["wall_s"]))
            if row.get("startup_s"):
                startup.append(row["startup_s"])
            if mode=="official":
                job = Job(**row["job"])
                history[name,job.family,job.case,job.readers].append(row["wall_s"])
    for name, lock in locks.items():
        rows = samples[name]
        completed = {Job(**r["job"]) for mode,r in rows if mode=="official"}
        jobs = list(suite("official", lock["config"]))
        capacity = next((r["metrics"]["acked_s"] for mode,r in rows
                         if mode=="pilot" and r["job"]["case"]=="capacity"
                         and r["config"]==lock["config"]), None)
        if not capacity:
            continue
        remaining = 0
        for job in jobs:
            if job in completed:
                continue
            same = history[name,job.family,job.case,job.readers]
            floor = {"high":10,"burst":10,"stress":10,"pressure":30}.get(job.case,0)
            remaining += median(same) if same else max(floor,job.count/capacity)
        planned[name] = remaining
    if not planned:
        return title + " · Chưa đủ mẫu pilot."
    total = len(samples)
    # Early estimates extrapolate completed pilots to profiles still awaiting tuning.
    baseline = median(locks[k]["rough_transport_seconds"] for k in planned)
    seconds = sum(planned.values()) + (total-len(planned))*baseline
    intervals = sorted((min(s for s,_ in group),max(e for _,e in group))
                       for group in launches_seen.values())
    # Include service transitions and verification of input files outside the job timer.
    gaps = [b[0]-a[1] for a,b in zip(intervals,intervals[1:]) if 0<b[0]-a[1]<180]
    overhead = median(gaps) if gaps else (median(startup) if startup else 0)
    for rows in samples.values():
        for mode, count, launches in (("smoke",1,1),("pilot",12,3),("correctness",3,1)):
            measured = [r["wall_s"] for m,r in rows if m==mode]
            pool = [r["wall_s"] for group in samples.values() for m,r in group if m==mode]
            remaining = max(0,count-len(measured))
            seconds += remaining*(sum(pool)/len(pool) if pool else 0)
            seconds += (launches-ceil(len(measured)*launches/count))*overhead
        if not any(m=="official" for m,_ in rows):
            seconds += overhead
    if seconds<=0:
        return title + " · Chờ kiểm tra kết quả và xuất báo cáo."
    minutes = ceil(seconds/60)
    finish = now+timedelta(minutes=minutes)
    label = "Ước tính sơ bộ" if len(planned)<total else "Ước tính"
    return (f"{title} · **{finish:%H:%M ngày %d/%m/%Y}** giờ Việt Nam "
            f"· còn khoảng {minutes//60} giờ {minutes%60:02} phút nếu chạy liên tục.\n\n"
            f"{label} từ {len(planned)}/{total} cấu hình đã khóa và các lượt cùng kịch bản. "
            "Cấu hình chưa khóa tạm dùng trung vị pilot hiện có. Tính trọn lượt đang chạy, "
            "chưa tính thời gian chờ, thử lại và một phần chi phí phục hồi.")


def brokers(session):
    totals = Counter()
    failed = 0
    table = []
    samples, locks = {}, {}
    for broker, profiles in PROFILES.items():
        for profile in profiles:
            name = broker+"-"+profile
            base = ROOT/"phase5/results"/session/name
            values = Counter()
            samples[name] = []
            if (base/"lock.json").exists():
                locks[name] = json.loads((base/"lock.json").read_bytes())
            for mode in ("smoke","pilot","correctness","official"):
                for cpu in ((2,4,6) if mode=="pilot" else (None,)):
                    folder = base/mode if cpu is None else base/mode/str(cpu)
                    latest = {}
                    for row in sorted(records(folder),key=lambda r:r["timestamp"]):
                        latest[json.dumps(row["job"],sort_keys=True)] = row
                    failed += sum(not r["passed"] for r in latest.values())
                    good = [r for r in latest.values() if r["passed"] and
                            (mode!="official" or r["isolation"]=="OFFICIAL_ISOLATED")]
                    values[mode] += len(good)
                    samples[name].extend((mode,r) for r in good)
            totals.update(values)
            table.append(f"| {name} | {values['smoke']}/1 | {values['pilot']}/12 | "
                         f"{values['correctness']}/3 | {values['official']}/76 |")
    return totals, failed, table, samples, locks


def active_session():
    return read(ROOT/"data_artifacts/phase5_chain/session.txt").strip() or "msg1"


def render(session, analytics=None):
    state6, counts6, detail6 = analytics or phase6_progress(ROOT)
    stream = read(P3/"progress.md")
    match = re.search(r"\*\*(.*?) · (\d+)/265 lượt · còn (\d+) · (\d+) lần thử lỗi",stream)
    if not match:
        raise ValueError("Không đọc được tiến độ Phase 3")
    state, n, left, errors = match.groups()
    n = int(n)
    if n==265:
        from phase4.chain import valid_checks
        state = "Đã xác minh" if valid_checks(P3/"checks.csv") else "Chờ xác minh"
    marker = read(CHAIN).splitlines()
    stage = marker[2] if len(marker)>2 else "Chưa có tín hiệu"
    fresh = CHAIN.exists() and time.time()-CHAIN.stat().st_mtime < 180
    counts, verified = gold()
    done = sum(counts.values())
    if verified:
        gold_state = "Đã xác minh"
    elif stage=="Stopped":
        gold_state = "Điều phối đã dừng"
    elif n<265 or stage.startswith(("Phase 3","phase3")):
        gold_state = "Chờ Phase 3"
    elif fresh:
        gold_state = stage
    else:
        gold_state = "Chờ cập nhật"
    totals, failed, table, samples, locks = brokers(session)
    p5 = sum(totals.values())
    p5_state = ("Có lượt lỗi" if failed else "Chờ tổng hợp" if p5==552 else "Đang thực hiện"
                if p5 else "Sẵn sàng kiểm tra tài nguyên" if verified else "Chờ Phase 3 và 4")
    if state == "Đang chạy" and time.time()-(P3/"progress.md").stat().st_mtime>180:
        state = "Chưa có cập nhật mới"
    handoff = ROOT/"data_artifacts/phase5_chain/progress.md"
    marker5 = read(handoff).splitlines() if session==active_session() else []
    stage5 = marker5[2] if len(marker5)>2 else ""
    active5 = bool(stage5) and time.time()-handoff.stat().st_mtime<180
    waiting = ""
    if stage5=="measure" and active5 and len(marker5)>4:
        log_name = marker5[4].split(" ",1)[0]
        if re.fullmatch(r"[0-9-]+measure[.]log",log_name):
            log = handoff.parent/log_name
            if log.exists():
                with log.open("rb") as f:
                    f.seek(max(0,log.stat().st_size-2048))
                    last = f.read().decode("utf8","replace").strip().splitlines()
                if last and last[-1].startswith("Waiting "):
                    waiting = last[-1][8:]
    if stage5=="Completed" and p5==552 and not failed:
        p5_state = "Đã xác minh"
    elif stage5=="Stopped":
        p5_state = "Điều phối đã dừng"
    elif active5 and stage5=="Waiting":
        p5_state = "Chờ tài nguyên" if verified else "Tự động chờ Phase 4"
    elif active5:
        p5_state = "Chờ tài nguyên" if waiting else "Đang đo" if stage5=="measure" else stage5
    elif stage5:
        p5_state = "Tín hiệu cũ"
    detail5 = "Đã bật chuyển tiếp tự động sau khi Phase 4 được xác minh." if active5 and stage5=="Waiting" else ""
    detail4 = marker[4] if stage=="Waiting for Phase 4" and len(marker)>4 else ""
    lines = stream.splitlines()
    current = [s for s in lines if s.startswith(("Đang đo ","Lượt chưa ghi","Còn khoảng ","Có "))][:3]
    if n==265 or state=="Chưa có cập nhật mới":
        current = []
    matrix = [s for s in lines if s.startswith("|")]
    stamp = next((s for s in lines if s.startswith("Cập nhật lúc")),"")
    heartbeat = "Có tín hiệu" if fresh else "Tín hiệu cũ hoặc chưa có"
    if stage in ("Completed","Stopped"):
        heartbeat = "Đã kết thúc"
    clock = datetime.now(TZ)
    now = clock.strftime("%H:%M:%S · %d/%m/%Y")
    updated = datetime.fromtimestamp(handoff.stat().st_mtime,TZ) if marker5 else clock
    eta = phase5_eta(stage5,active5,updated,samples,locks,clock)
    if waiting:
        eta += f"\n\n**Đang chờ tài nguyên.** {waiting}. Dự báo giả định có thể tiếp tục ngay."
    if stage5=="Stopped" and len(marker5)>4:
        eta += " " + marker5[4]
    return f"""# Tiến độ benchmark kiến trúc A2

Cập nhật **{now}** · Giờ Việt Nam

| Giai đoạn | Trạng thái | Kết quả hoặc phạm vi |
|---|---|---|
| 0 · Phân tích và chuẩn hóa | Hoàn thành | [347 miền](benchmark/phase_0_1_data_and_system_analysis.md) · [13.940 lịch sử, 3.211 mới, 5.148 stress](benchmark/phase_0_2_methodology.md) |
| 1 · Lưu trữ | Hoàn thành | [HDFS 1 NameNode, 3 DataNode, RF2, ORC Snappy](benchmark/phase_1_final/report.md) · xác nhận 2/2 |
| 2 · Batch | Hoàn thành | [B0 Python + Polars](benchmark/phase_2/v2/report.md) đạt 8/8 ở 5 GiB. [7 lượt hết RAM](benchmark/phase_2/v2/retries.md) đạt khi chạy lại bỏ trần |
| [3 · Streaming](../phase3/v2/a2/reports/progress.md) | **{state}** | **{percent(n,265)}** · còn {left} lượt |
| [4 · Gold Database](phase4_database_report.md) | {gold_state} | {percent(done,321)} · gồm warm-up |
| [5 · Message Broker](phase5_broker_report.md) | {p5_state} | {percent(p5,552)} · riêng Q1–Q6 đạt {totals['official']}/456 |
| [6.0 · Khả thi phân tích](phase6_0_feasibility_report.md) | Đã kiểm chứng | 28 chức năng · 11 READY · 17 PARTIAL |
| [6.1 · Thiết kế truy vấn](phase6_1_query_design.md) | Đã kiểm chứng | AQ0–AQ8 · 31 kết quả tham chiếu · 20 kiểm thử đạt |
| [6.2 · Chuẩn bị công nghệ](phase6_2_technology_design.md) | IMPLEMENTED | V3 · 4 cấu hình benchmark, ChangeSet · [Dataset S/M/L](phase6_datasets.md) |
| [6.3 · Benchmark phân tích](phase6_progress.md) | {state6} | {counts6} |
| [6.4 · Chuẩn bị tích hợp](phase6_4_integration_design.md) | IMPLEMENTED | V3 · truy vấn qua engine, thử cục bộ AN1/AN2 · chưa tích hợp production |
| [7.0 · Kiến trúc và kế hoạch tích hợp](phase7/phase7_progress.md) | Đã chốt thiết kế | HDFS 3 DataNode RF3 · Python + Polars · Flink · MongoDB · RabbitMQ · DuckDB |
| [7.7 · Tối ưu tích hợp](phase7/phase7_7_progress.md) | Đang thực hiện | Profiling, kiểm tra tính đúng đắn và đo lại toàn hệ thống |
| 7.1–7.6 · Tích hợp và đo toàn hệ thống | Hoàn thành trên Docker | [1.000/1.000 bài](phase7/phase7_6_system_benchmark.md) · [dựng lại 67 ngày](phase7/phase7_3_batch_verification.md) · [7 dịch vụ](phase7/phase7_5_recovery.md) · 28 chức năng |
| 8 · Triển khai và giám sát | Chưa chạy | Kiểm thử vận hành và theo dõi hệ thống |

## Phase 3 · Streaming

{stamp} Ghi nhận **{errors} lần thử lỗi**. Lượt thử lại cùng khóa chỉ tính một lần khi đạt.

{(chr(10)*2).join(current)}

{chr(10).join(matrix)}

S0 Python tuần tự · S1 Multiprocessing · S2 Quix · S3 Spark · S4 Flink. Tỷ lệ tính theo lượt, thời lượng mỗi lượt có thể khác nhau.

## Phase 4 · Gold Database

**{heartbeat}** từ bộ điều phối Phase 3 → 4. Bước ghi nhận gần nhất là `{stage}`. Bộ điều phối chờ xác minh đủ Phase 3 và kiểm tra tài nguyên trước khi chạy Gold.{(" " + detail4) if detail4 else ""}

| Phiên gold1 | DuckDB | PostgreSQL | MongoDB |
|---|---:|---:|---:|
| Lượt chính thức đạt | {counts['duckdb']}/107 | {counts['postgres']}/107 | {counts['mongodb']}/107 |

## Phase 5 · Message Broker

{eta}

Phiên `{session}` · còn {max(0,552-p5)} lượt · {failed} lượt lỗi đã ghi. [Hướng dẫn chạy](../phase5/README.md) · [Ma trận](phase5_benchmark_methodology.md).{(" " + detail5) if detail5 else ""}

| Cấu hình | Smoke | Pilot | Q0 | Q1–Q6 |
|---|---:|---:|---:|---:|
{chr(10).join(table)}
| **Tổng** | {totals['smoke']}/6 | {totals['pilot']}/72 | {totals['correctness']}/18 | {totals['official']}/456 |

{detail6}

[Chi tiết Phase 6](phase6_progress.md) · [Phương pháp](phase6_3_benchmark_methodology.md) · [Ma trận](../phase6/reports/matrix_v3.csv)

---

Nguồn gồm tiến độ Phase 3, trạng thái điều phối cục bộ và JSON kết quả từng lượt của Phase 4–6. GitHub hiển thị ảnh chụp tại lần push. Làm mới từ thư mục gốc bằng `python scripts/benchmark_progress.py --session {session}`. Thêm `--watch` để kiểm tra mỗi 30 giây trên máy, dừng bằng Ctrl+C hoặc tạo tệp `data_artifacts/benchmark_progress.stop`.
"""


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--session")
    parser.add_argument("--watch",action="store_true")
    args = parser.parse_args()
    stop = ROOT/"data_artifacts/benchmark_progress.stop"
    while True:
        if args.watch and stop.exists():
            break
        try:
            session = args.session or active_session()
            if not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}",session):
                parser.error("Invalid session")
            analytics = phase6_progress(ROOT)
            stamp = datetime.now(TZ).strftime("%H:%M:%S · %d/%m/%Y")
            body = analytics[2].removeprefix("## Phase 6 · Analytics").lstrip()
            detail = f"# Tiến độ Phase 6 · Analytics\n\nCập nhật **{stamp}** · Giờ Việt Nam\n\n{body}\n\n[Tiến độ tổng thể](benchmark_progress.md) · [Ma trận](../phase6/reports/matrix_v3.csv)\n"
            for target,content in ((TARGET.with_name("phase6_progress.md"), detail),
                                   (TARGET, render(session,analytics))):
                if read(target).splitlines()[3:] != content.splitlines()[3:]:
                    temp = target.with_suffix(f".{os.getpid()}.tmp")
                    temp.write_text(content, encoding="utf8")
                    temp.replace(target)
        except (OSError,ValueError,KeyError) as exc:
            if not args.watch:
                raise
            print(exc,flush=True)
        if not args.watch:
            break
        time.sleep(30)


if __name__=="__main__":
    main()
