"""Read-only observer for benchmark outputs. Writes only docs/benchmark_progress.md."""
import argparse
from collections import Counter
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from phase5.plans import PROFILES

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


def brokers(session):
    totals = Counter()
    failed = 0
    table = []
    for broker, profiles in PROFILES.items():
        for profile in profiles:
            name = broker+"-"+profile
            base = ROOT/"phase5/results"/session/name
            values = Counter()
            for mode in ("smoke","pilot","correctness","official"):
                for cpu in ((2,4,6) if mode=="pilot" else (None,)):
                    folder = base/mode if cpu is None else base/mode/str(cpu)
                    latest = {}
                    for row in sorted(records(folder),key=lambda r:r["timestamp"]):
                        latest[json.dumps(row["job"],sort_keys=True)] = row
                    failed += sum(not r["passed"] for r in latest.values())
                    values[mode] += sum(r["passed"] and (mode!="official" or
                        r["isolation"]=="OFFICIAL_ISOLATED") for r in latest.values())
            totals.update(values)
            table.append(f"| {name} | {values['smoke']}/1 | {values['pilot']}/12 | "
                         f"{values['correctness']}/3 | {values['official']}/76 |")
    return totals, failed, table


def render(session):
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
    totals, failed, table = brokers(session)
    p5 = sum(totals.values())
    p5_state = ("Có lượt lỗi" if failed else "Chờ tổng hợp" if p5==552 else "Đang thực hiện"
                if p5 else "Sẵn sàng kiểm tra tài nguyên" if verified else "Chờ Phase 3 và 4")
    if state == "Đang chạy" and time.time()-(P3/"progress.md").stat().st_mtime>180:
        state = "Chưa có cập nhật mới"
    handoff = ROOT/"data_artifacts/phase5_chain/progress.md"
    marker5 = read(handoff).splitlines() if session=="msg1" else []
    stage5 = marker5[2] if len(marker5)>2 else ""
    active5 = bool(stage5) and time.time()-handoff.stat().st_mtime<180
    if stage5=="Completed" and p5==552 and not failed:
        p5_state = "Đã xác minh"
    elif stage5=="Stopped":
        p5_state = "Điều phối đã dừng"
    elif active5 and stage5=="Waiting":
        p5_state = "Chờ tài nguyên" if verified else "Tự động chờ Phase 4"
    elif active5:
        p5_state = stage5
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
    now = datetime.now(TZ).strftime("%H:%M:%S · %d/%m/%Y")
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
| 6 · Analytics & Query | Chưa chốt | Truy vấn thống kê, tìm kiếm và cache |
| 7 · Tích hợp | Chưa chạy | Kiểm tra toàn luồng với các công nghệ được chọn |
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

Phiên `{session}` · {failed} lượt lỗi ở lần thử gần nhất. [Hướng dẫn chạy](../phase5/README.md) · [Ma trận](phase5_benchmark_methodology.md).{(" " + detail5) if detail5 else ""}

| Cấu hình | Smoke | Pilot | Q0 | Q1–Q6 |
|---|---:|---:|---:|---:|
{chr(10).join(table)}
| **Tổng** | {totals['smoke']}/6 | {totals['pilot']}/72 | {totals['correctness']}/18 | {totals['official']}/456 |

---

Nguồn gồm tiến độ Phase 3, trạng thái điều phối cục bộ và JSON kết quả từng lượt của Phase 4–5. GitHub hiển thị ảnh chụp tại lần push. Làm mới từ thư mục gốc bằng `python scripts/benchmark_progress.py --session {session}`. Thêm `--watch` để kiểm tra mỗi phút trên máy, dừng bằng Ctrl+C hoặc tạo tệp `data_artifacts/benchmark_progress.stop`.
"""


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--session",default="msg1")
    parser.add_argument("--watch",action="store_true")
    args = parser.parse_args()
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}",args.session):
        parser.error("Invalid session")
    stop = ROOT/"data_artifacts/benchmark_progress.stop"
    temp = TARGET.with_suffix(f".{os.getpid()}.tmp")
    while True:
        if args.watch and stop.exists():
            break
        try:
            content = render(args.session)
            if read(TARGET).splitlines()[3:] != content.splitlines()[3:]:
                temp.write_text(content,encoding="utf8")
                temp.replace(TARGET)
        except (OSError,ValueError,KeyError) as exc:
            if not args.watch:
                raise
            print(exc,flush=True)
        if not args.watch:
            break
        time.sleep(60)


if __name__=="__main__":
    main()
