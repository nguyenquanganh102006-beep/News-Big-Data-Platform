"""Run python -m scripts.simulation.sim_progress [--once] in the repository root."""

from datetime import datetime, timedelta, timezone
import sys
import time
from pathlib import Path

from pymongo import MongoClient

from scripts.backfill.history_monitor import docker, number, publish, read
from scripts.simulation.sim_launch import FOLDER, HISTORY, NAME, WORKER

REPORT = Path("docs/phase7/sim124_progress.md")
VN = timezone(timedelta(hours=7))


def report(client):
    if (FOLDER / "direct.lock").exists():
        return True  # sim_direct owns the progress report after the handoff
    daily = read(FOLDER / "daily.json")
    job = read(FOLDER / "status.json")
    history = read(HISTORY)
    running = set(docker("ps", "--format", "{{.Names}}").splitlines())
    done = job["completed"]
    total = sum(daily.values())
    count = job["processed"]
    now = datetime.now(VN)
    active = NAME in running
    complete = job["state"] == "complete"
    state = (
        "Hoàn tất"
        if complete
        else "Đã dừng"
        if not active
        else ("Chờ chuyển lượt" if job["state"] == "ready" else "Đang chạy Batch v4")
    )
    gate = FOLDER / "go"
    speed = eta = "Chưa đủ dữ liệu"
    if gate.exists() and count:
        start = datetime.fromtimestamp(gate.stat().st_mtime, VN)
        checkpoint = datetime.fromisoformat(job["updated"]).astimezone(VN)
        elapsed = (checkpoint - start).total_seconds()
        if elapsed > 0:
            rate = count / elapsed
            speed = f"{rate:.2f} bài/giây · {number(round(rate * 3600))} bài/giờ"
            end = checkpoint + timedelta(seconds=(total - count) / rate)
            if active and not complete and end > now:
                eta = end.strftime("%H:%M ngày %d/%m/%Y")
    history_count = sum(r["unique"] for r in history["completed"].values())
    history_state = (
        "Hoàn tất"
        if history["state"] == "complete"
        else "Đang chạy"
        if WORKER in running
        else "Tạm dừng"
    )
    gold = {}
    merged_note = "Chưa đọc được số liệu hợp nhất."
    try:
        db = client.phase7_sim124
        with client.start_session(snapshot=True) as session:
            rev = db.head.find_one({"_id": "gold"}, session=session)["revision"]
            gold = {
                k: db[k].count_documents({}, hint="_id_", session=session)
                for k in ("events", "links", "reviews", "catalog")
            }
            gold_note = f"Gold revision {rev} · {number(gold['catalog'])} bài trong MongoDB."
            live = client.phase7_live
            marker = live.head.find_one({"_id": "merged"}, session=session)
            if marker:
                real = live.events.count_documents({}, hint="_id_", session=session)
                extra = live.canonical_sim_events.count_documents({}, hint="_id_", session=session)
                merged_note = (
                    f"**Merged Gold · {number(real + extra)} vụ** gồm {number(real)} vụ thật "
                    f"và {number(extra)} vụ mô phỏng đã công bố đến revision {marker['revision']}."
                )
    except Exception as exc:
        gold_note = f"Không đọc được MongoDB ({type(exc).__name__})."
    rows = [
        "# Tiến độ mô phỏng tai nạn · Phase 7",
        "",
        f"**{state}** · Cập nhật {now:%H:%M:%S ngày %d/%m/%Y} (giờ Việt Nam)",
        "",
        f"**{number(count)} / {number(total)} bài ({count / total:.2%})** · "
        f"{len(done)}/{len(daily)} ngày đã xác nhận · Còn {number(total - count)} bài.",
        "",
        f"Ngày dữ liệu UTC hiện tại **{job.get('day', '—')}**. "
        f"Checkpoint lúc {datetime.fromisoformat(job['updated']).astimezone(VN):%H:%M:%S ngày %d/%m}.",
        "",
        f"- Tốc độ trung bình đến checkpoint gần nhất · {speed}",
        f"- Dự kiến xong mô phỏng · {eta if active and not complete else '—'}",
        "- Ước tính thay đổi theo số bài mỗi ngày và thời gian ghép vụ.",
        "",
        merged_note,
        "",
        "## Kết quả xử lý trong kho mô phỏng",
        "",
        "| Chỉ số | Số lượng |",
        "|---|---:|",
        "| Bài gốc tại revision 124 | 10.449 |",
        "| Bài giả lập đã tạo | 94.041 |",
        *[
            f"| {label} | {number(sum(x[k] for x in done.values()))} |"
            for k, label in (
                ("accidents", "Bài tai nạn"),
                ("duplicates", "Trùng nội dung"),
                ("matching", "Bài đưa vào ghép vụ"),
            )
        ],
        *[
            f"| {label} | {number(gold.get(k))} |"
            for k, label in (
                ("links", "Bài đã ghép"),
                ("reviews", "Chờ duyệt"),
                ("events", "Vụ tai nạn trong Gold"),
            )
        ],
        "",
        gold_note + " Gold có thể đi trước checkpoint trong lúc kiểm tra ngày vừa ghi.",
        "",
        "## Các ngày vừa hoàn tất",
        "",
        "| Ngày UTC | Bài | Trùng | Đã ghép | Revision |",
        "|---|---:|---:|---:|---:|",
        *[
            f"| {d} | {daily[d]} | {done[d]['duplicates']} | {done[d]['linked']} | {done[d]['revision']} |"
            for d in sorted(done, reverse=True)[:7]
        ],
        "",
        "## Luồng lịch sử thật",
        "",
        f"[{history_state}](historical_backfill_progress.md) · {number(history_count)} bài · "
        f"revision {history['revision']}. Luồng lịch sử được lên lịch chạy tiếp sau khi mô phỏng đối soát thành công.",
        "",
        "File cục bộ cập nhật mỗi 30 giây. GitHub lưu ảnh chụp tại lần push gần nhất.",
        "Xem [phương pháp mô phỏng](sim124.md).",
        "",
    ]
    publish(REPORT, "\n".join(rows))
    return complete and (WORKER in running or history["state"] == "complete")


if __name__ == "__main__":
    with MongoClient(
        "mongodb://127.0.0.1:27027/?directConnection=true&replicaSet=a2",
        serverSelectionTimeoutMS=4000,
        socketTimeoutMS=15000,
    ) as client:
        while True:
            try:
                if report(client) or "--once" in sys.argv:
                    break
            except Exception as error:
                if "--once" in sys.argv:
                    raise
                print(type(error).__name__, str(error)[:120], flush=True)
            time.sleep(30)
