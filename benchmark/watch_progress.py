"""Read-only monitoring of the P6 CUDA series. Writes one Markdown file."""
import argparse
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
from pathlib import Path
from statistics import median
import subprocess
import time

ROOT = Path(__file__).resolve().parents[1]
HOME = ROOT / "data_artifacts/architecture_benchmark"
TARGET = ROOT / "plan/tien_do_benchmark.md"
TZ = timezone(timedelta(hours=7))
LABELS = {f"mixed_{s}_{p}": f"{s.title()} · {label}"
          for p, label in (("holdout", "tin mới"), ("overlap", "trùng lịch sử"))
          for s in ("batch", "kappa", "lambda")}


def read(path, expected=None):
    raw = path.read_bytes()
    if expected and sha256(raw).hexdigest() != expected:
        raise ValueError(f"Sai mã băm {path.name}")
    return json.loads(raw)


def active_containers():
    try:
        result = subprocess.check_output(
            ["docker", "ps", "--filter", "name=news-role-benchmark-worker-q-",
             "--format", "{{.Names}}"], timeout=12, text=True)
        return set(result.splitlines())
    except (OSError, subprocess.SubprocessError):
        return None


def cross_progress(exp, now, containers):
    marker = exp/"p7_live_cross_v1.json"
    if not marker.exists():
        return "", True
    state = read(marker)
    jobs = read(exp/"p7_live_cross_v1_plan.json", state["plan_sha256"])["jobs"]
    rows = {}
    phase = state["phase"]
    complete = phase.startswith("gate_queue_complete")
    done = 0
    for job in jobs:
        name = job["name"]
        if not name.startswith("cross_") or name.rsplit("_",1)[-1] not in ("r1","r2","r3","r4","r5"):
            continue
        _, engine, broker, cap, rep = name.split("_")
        label = (engine.title(), "Redis" if broker=="redis512" else "Kafka", int(cap))
        columns = rows.setdefault(label, ["—"]*5)
        steps = state["steps"]
        if all(steps.get(name+suffix, {}).get("status")=="passed"
               for suffix in ("_start", "", "_check", "_stop")):
            done += 1
            columns[int(rep[1:])-1] = "Đạt"
        elif phase.startswith(name):
            job_state = steps[phase]
            attempt = job_state["attempts"][-1]
            minutes = (now-datetime.fromisoformat(attempt["started_at"])).total_seconds()/60
            status = {"_start":"Mở dịch vụ","_check":"Đối chiếu","_stop":"Đóng dịch vụ"}.get(phase[len(name):])
            if state.get("error") or job_state["status"]=="failed":
                status = "Cần kiểm tra"
            elif not status:
                cmd = attempt["command"]
                status = (f"Đang đo {minutes:.0f} phút" if containers and cmd[cmd.index("--name")+1] in containers
                          else "Chờ xác nhận")
            columns[int(rep[1:])-1] = status
    if len(rows)!=8 or (complete and done!=40):
        raise ValueError("Incomplete P7 plan")
    lines = [f"## P7 · Kiểm tra tương tác · {done}/40 lượt đạt", "",
             "Mỗi lượt chạy 1.000 tin ở tốc độ 5 tin/giây. Giới hạn lô là số tin tối đa mỗi lần đọc. "
             "Chỉ tính khi đã kiểm tra Silver, Gold, dữ liệu phục vụ, dashboard và đóng dịch vụ thử nghiệm.",
             "", "| Xử lý | Hàng đợi | Giới hạn lô | Vòng 1 | Vòng 2 | Vòng 3 | Vòng 4 | Vòng 5 |",
             "|---|---|---:|---|---|---|---|---|"]
    for (engine,broker,size), values in sorted(rows.items()):
        lines.append(f"| {engine} | {broker} | {size} | " + " | ".join(values) + " |")
    return "\n".join(lines)+"\n", complete


def progress(exp, now, containers):
    samples = {key: [] for key in LABELS}
    matrix = {key: ["—"]*5 for key in LABELS}
    done = reports = slow = messages = 0
    answers = set()
    pending = []
    current = None
    status = "Đang chờ xác nhận tiến trình"
    for i in range(5):
        suffix = f"_r{i+1}" if i else ""
        name = "p6_mixed_cuda_v2"+suffix
        marker = exp/(name+".json")
        state = read(marker) if marker.exists() else {}
        plan = read(exp/(name+"_plan.json"), state.get("plan_sha256"))
        order = [job["name"] for job in plan["jobs"]]
        if len(order) != 6 or set(order) != set(LABELS):
            raise ValueError("Kế hoạch P6 đã đổi")
        report = exp/("p6_cuda_report_v2"+suffix+".json")
        if report.exists() and read(report)["phase"].startswith("gate_queue_complete"):
            result = next(iter(read(report)["steps"].values()))["evidence"]
            reports += read(Path(result["path"]), result["sha256"])["status"] == "passed"
        for key in order:
            job = state.get("steps", {}).get(key, {})
            if job.get("status") == "passed":
                evidence = job["evidence"]
                record = read(Path(evidence["path"]), evidence["sha256"])
                if (record["status"] != "passed" or record["observed_messages"] != 1000
                        or key != f"mixed_{record['strategy']}_{record['profile']}"
                        or not record["production_pointer_unchanged"] or not record["business_source_unchanged"]):
                    raise ValueError("Kết quả P6 chưa hợp lệ")
                timing = record["timing"]
                minutes = timing["active_s"]/60
                samples[key].append(minutes)
                matrix[key][i] = f"{minutes:.1f}"
                done += 1
                messages += record["observed_messages"]
                slow += timing["above_60s"]
                answers.add(record["final_answer_sha256"])
                continue
            pending.append(key)
            if not job.get("attempts"):
                continue
            attempt = job["attempts"][-1]
            command = attempt["command"]
            container = command[command.index("--name")+1]
            if containers is None:
                status = "Chưa kết nối được Docker"
            elif container in containers:
                elapsed = (now-datetime.fromisoformat(attempt["started_at"])).total_seconds()/60
                current = (key, elapsed)
                status = f"Vòng {i+1}/5 · {LABELS[key]} · đã chạy {elapsed:.0f} phút"
                matrix[key][i] = "Đang chạy"
            elif job["status"] == "failed":
                matrix[key][i] = "Cần kiểm tra"
                status = f"Chờ kiểm tra lại {LABELS[key]} hoặc nhận kết quả sau mất kết nối"
    if done == 30:
        status = "Đã đối chiếu đủ 5 vòng" if reports == 5 else "Đang chờ đối chiếu kết quả"
    eta = ""
    if current and all(samples[k] for k in pending):
        duration = sum(median(samples[k]) for k in pending[1:])
        duration += max(0, median(samples[current[0]]) - current[1])
        finish = now + timedelta(minutes=duration)
        eta = (f"\nDự kiến xong phép đo này khoảng **{finish:%H:%M ngày %d/%m}** theo trung vị "
               "từng kịch bản đã chạy. Chưa tính thời gian khởi động, thử lại hoặc P7–P8.\n")
    total = sum(sum(v) for v in samples.values())
    agreement = ("Tất cả lượt đã kiểm tra có cùng mã băm kết quả cuối." if len(answers) == 1
                 else f"Số mã băm kết quả cuối khác nhau là {len(answers)}.")
    rows = [f"| {LABELS[k]} | " + " | ".join(matrix[k]) + " |" for k in LABELS]
    table = "\n".join(rows)
    tested = (ROOT/"benchmark/results/p7_native_w3_20261223.json").is_file()
    dashboard = "AppTest W3 đã chạy, còn 5 vụ chưa khớp tỉnh ở mỗi kho" if tested else "Chưa nghiệm thu"
    cross, finished = cross_progress(exp, now, containers)
    return f"""# Tiến độ benchmark kiến trúc

Cập nhật lúc **{now:%H:%M:%S ngày %d/%m/%Y}** theo giờ Việt Nam. Nếu mốc này đứng yên quá 3 phút khi đang đo, cần kiểm tra lại bộ theo dõi.

{cross}
## P6 · Phát lại lịch sử cùng tin mới

**{done}/30 lượt đạt kiểm tra ({done/30:.0%})** · {reports}/5 vòng đã đối chiếu · {30-done} lượt chưa xong.

{status}
{eta}
Các lượt đã đạt dùng tổng cộng {int(total//60)} giờ {int(total%60)} phút xử lý. Có {slow:,}/{messages:,} lượt tin mất hơn 60 giây để hiển thị. {agreement}

### Thời gian xử lý từng lượt, tính bằng phút

| Kịch bản | Vòng 1 | Vòng 2 | Vòng 3 | Vòng 4 | Vòng 5 |
|---|---:|---:|---:|---:|---:|
{table}

Mỗi lượt nạp lại lịch sử và nhận 1.000 tin ở tốc độ 5 tin/giây. Nhóm tin mới tách 1.000 tin khỏi 238.106 tin lịch sử rồi đưa lại trong lúc phát. Nhóm trùng giữ đủ lịch sử và phát lại 1.000 tin đã có. Batch công bố một lần. Kappa và Lambda công bố sau lịch sử, sau 512 tin và khi nhận đủ 1.000 tin. Khi dữ liệu thay đổi, bước dựng Silver và Gold chạy lại. Các lượt dùng chung máy nên chạy lần lượt.

## Toàn bộ kế hoạch

| Mục | Đã kiểm tra | Còn lại |
|---|---|---|
| P0 | Đóng băng dữ liệu, mã và đối chứng A2 | Kiểm tra mã băm khi chạy |
| P1 | Bộ xử lý, 5 cặp chạy toàn lịch sử, cửa sổ ghép sự kiện | Kiểm chứng tương tác với kho và hàng đợi |
| P2 | Lưu cục bộ, HDFS và định dạng | Kiểm tra cùng bộ xử lý thay thế |
| P3 | SQL, NoSQL, đồ thị và phục hồi giao dịch | Kiểm tra đường ghi Gold hoàn chỉnh |
| P4 | Kafka và Redis, 75 lượt tổng hợp | Kiểm tra kích thước lô và tồn đọng |
| P5 | Truy vấn W6, tìm kiếm và bộ nhớ đệm | Rà công nghệ còn thiếu |
| P6 | {done}/30 lượt phát lại hỗn hợp | Đánh giá độ trễ, sửa sai và phục hồi |
| P7 | {dashboard} | Kiểm chứng tổ hợp, lỗi và phục hồi |
| P8 | Chưa chuyển luồng | Canary dữ liệu mới, rollback và giám sát |

Hai bảng đo P6 và P7 lấy từ nhật ký và Docker. Các mục khác là tổng hợp ngày 23/12/2026. Tỷ lệ P6 chỉ tính cho phép đo phát lại hỗn hợp.

[Kế hoạch](benchmark_kien_truc_theo_vai_tro.md) · [Đánh giá từng vai trò](../docs/benchmark_decisions_2026_12_23.md) · [Báo cáo chi tiết](../docs/benchmark_progress_2026_12_22.md)

Lệnh cập nhật từ thư mục dự án là `python benchmark/watch_progress.py --watch`. Bộ theo dõi đọc lại mỗi phút và tự kết thúc khi các hàng đợi được theo dõi đã hoàn tất.
""", done == 30 and reports == 5 and finished


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--watch", action="store_true")
    args = parser.parse_args()
    exp = HOME/read(HOME/"current.json")["experiment"]
    while True:
        try:
            content, complete = progress(exp, datetime.now(TZ), active_containers())
            tmp = TARGET.with_suffix(".md.tmp")
            tmp.write_text(content, encoding="utf-8")
            tmp.replace(TARGET)
            if complete or not args.watch:
                break
        except (OSError, json.JSONDecodeError) as exc:
            if not args.watch:
                raise
            print(exc, flush=True)
        time.sleep(60)
