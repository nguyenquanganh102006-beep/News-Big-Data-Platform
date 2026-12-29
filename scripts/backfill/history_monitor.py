"""Read-only host monitor for the live historical Batch v4 job.

Run from the project root with python -m scripts.backfill.history_monitor [--once].
Only status.json is authoritative for verified days. MongoDB counts can be
ahead of that checkpoint while the worker validates a committed partition.
"""

import argparse
from collections import Counter
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import subprocess
import time
from urllib.request import urlopen

from pymongo import MongoClient


ROOT = Path("data_artifacts/phase7/historical_backfill")
REPORT = Path("docs/phase7/historical_backfill_progress.md")
# One-time source audit for this migration. Do not count imported rows in
# /a2_live again when calculating the physical input inventory.
LEGACY = {
    "namespace": "/a2",
    "manifests": 103,
    "physical_rows": 1410,
    "excluded": {"rss1000": 1000, "pilot_C03": 120, "smoke_fault": 290},
}
STATES = {
    "confirmed": "Đã kiểm tra phân vùng",
    "checking_api": "Đang đối soát cả nhóm qua API",
    "waiting_input": "Chờ xuất Parquet theo ngày",
    "importing": "Đang nhập Bronze vào HDFS",
    "batch": "Đang xử lý Batch v4",
    "replay": "Đang kiểm tra chạy lại",
    "await_dashboard": "Chờ xác nhận Dashboard",
    "committed": "Đã xác nhận ngày xử lý",
    "complete": "Đã hoàn tất",
    "error": "Lỗi",
    "retrying": "Đang thử lại",
}


def read(path):
    return json.loads(path.read_bytes()) if path.exists() else {}


def publish(path, text):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    tmp.write_text(text, encoding="utf8")
    tmp.replace(path)


def gold(db, previous):
    with db.client.start_session(snapshot=True) as snap:
        head = db.head.find_one({"_id": "gold"}, session=snap)
        if not head:
            raise RuntimeError("Gold chưa được khởi tạo")
        revision = head["revision"]
        if previous.get("revision") == revision:
            return previous
        labels = Counter()
        duplicates = 0
        for row in db.catalog.aggregate(
            [
                {
                    "$group": {
                        "_id": {"label": "$accident_label", "duplicate": "$is_duplicate"},
                        "count": {"$sum": 1},
                    }
                }
            ],
            session=snap,
            maxTimeMS=90000,
        ):
            labels[row["_id"].get("label") or "unclassified"] += row["count"]
            if row["_id"].get("duplicate"):
                duplicates += row["count"]
        counts = {
            name: db[name].count_documents({}, session=snap, maxTimeMS=15000)
            for name in ("extracted", "articles", "links", "reviews", "events")
        }
        return dict(
            revision=revision,
            catalog=sum(labels.values()),
            labels=dict(labels),
            filtered=sum(labels.values()) - labels["unclassified"],
            accidents=labels["accident"],
            duplicates=duplicates,
            **counts,
        )


def docker(*args):
    return subprocess.run(
        ["docker", *args], capture_output=True, encoding="utf8", timeout=12, check=True
    ).stdout.strip()


def resources(project, worker):
    names = docker(
        "ps", "--filter", f"label=com.docker.compose.project={project}", "--format", "{{.Names}}"
    ).splitlines()
    running = worker in names or bool(
        docker("ps", "--filter", f"name=^/{worker}$", "--format", "{{.Names}}")
    )
    if running and worker not in names:
        names.append(worker)
    samples = {}
    if names:
        for line in docker("stats", "--no-stream", "--format", "{{json .}}", *names).splitlines():
            row = json.loads(line)
            samples[row["Name"]] = dict(cpu=row["CPUPerc"], memory=row["MemUsage"])
    return {"worker_running": running, "worker": samples.get(worker, {}), "containers": samples}


def api_health(endpoint):
    with urlopen(endpoint.rstrip("/") + "/health", timeout=5) as response:
        current = json.load(response)
    if current.get("backend") != "mongodb" or current.get("status") != "ok":
        raise RuntimeError("Analytics chưa kết nối MongoDB Gold")
    return current


def progress(inv, job, now, running):
    days = job.get("completed", {})
    read_rows = sum(day["rows"] for day in days.values())
    processed = sum(day["unique"] for day in days.values())
    total = {d: n for d, n in inv.get("daily", {}).items() if n}
    remaining = sum(n for day, n in total.items() if day not in days)
    stage = str(job.get("stage", ""))
    window = ""
    if total:
        length = 1 if stage == "pilot" else int(stage) if stage.isdecimal() else None
        start = min(sorted(total, reverse=True)[:length])
        window = f"{start} → {max(total)}"
    elapsed = rate = eta = None
    if job.get("started_at"):
        start = datetime.fromisoformat(job["started_at"].replace("Z", "+00:00"))
        end = now
        if job.get("state") in ("complete", "error") and job.get("updated_at"):
            end = datetime.fromisoformat(job["updated_at"].replace("Z", "+00:00"))
        elapsed = max(0, int((end - start).total_seconds()))
        if elapsed and processed:
            rate = processed / elapsed
            if running and remaining and job.get("state") not in ("error", "await_dashboard"):
                eta = (now + timedelta(seconds=remaining / rate)).isoformat(timespec="seconds")
    return dict(
        completed_days=len(days),
        total_days=len(total),
        read_rows=read_rows,
        window=window,
        processed_day_keys=processed,
        pending_day_keys=remaining if total else None,
        elapsed_seconds=elapsed,
        keys_per_second=rate,
        estimated_finish_utc=eta,
    )


def number(value):
    return f"{value:,}".replace(",", ".") if isinstance(value, int) else "—"


def markdown(data):
    inv, job, db, proc = (data[key] for key in ("inventory", "job", "gold", "progress"))
    resource = data["resources"]
    worker = resource.get("worker", {})
    sources, langs = inv.get("sources", {}), inv.get("languages", {})
    legacy = data["legacy_hdfs"]
    physical = inv.get("physical_rows")
    scan = data.get("scan", {})
    state = job.get("state", "")
    phase = job.get("stage")
    stage = {"pilot": "Kiểm tra một ngày", "all": "Toàn bộ lịch sử"}.get(
        phase, f"{phase} ngày" if phase else "Đang chuẩn bị"
    )
    status = STATES.get(state, state or "Chờ checkpoint đầu tiên")
    if resource.get("worker_running") is False and state != "complete":
        status = "Batch không chạy. Trạng thái cuối — " + status
    elapsed = proc["elapsed_seconds"]
    rate = proc["keys_per_second"]
    api = data["analytics"].get("revision")
    lines = [
        "# Nạp dữ liệu lịch sử — Batch v4",
        "",
        f"Cập nhật {data['updated_at']} · **{status}**",
        "",
        f"Giai đoạn **{stage}** · Phạm vi UTC {proc['window'] or '—'} · "
        f"{'Đối soát lại' if job.get('revisit') else 'Ngày xử lý'} **{job.get('day') or '—'}** · "
        f"Đã xác nhận **{proc['completed_days']}/{proc['total_days'] or '—'} ngày có dữ liệu**.",
        "",
        f"MongoDB `{data['database']}` · Revision Gold **{number(db.get('revision'))}** · "
        f"Revision API **{number(api)}**.",
        *(
            [
                f"Đã kiểm tra riêng **{len(job.get('pending_days', []))} ngày** đang chờ đối soát nhóm. "
                "Số liệu bên dưới tính đến lần đối soát nhóm gần nhất."
            ]
            if db.get("checkpoint")
            else []
        ),
        "",
        "| Kiểm kê Bronze | Số lượng |",
        "|---|---:|",
        f"| Dòng vật lý local + HDFS cũ | {number(physical + legacy['physical_rows'] if physical is not None else None)} |",
        f"| Dòng vật lý local | {number(physical)} |",
        f"| Dòng hợp lệ | {number(inv.get('valid_rows'))} |",
        f"| Bài hợp lệ duy nhất | {number(inv.get('unique_articles'))} |",
        f"| Có / thiếu thân bài | {number(inv.get('with_content'))} / {number(inv.get('missing_content'))} |",
        f"| Nguồn Việt / Anh | {number(sources.get('vi'))} / {number(sources.get('en'))} |",
        f"| Bài Việt / Anh | {number(langs.get('vi'))} / {number(langs.get('en'))} |",
        f"| Ngày đăng UTC | {inv.get('earliest') or '—'} → {inv.get('latest') or '—'} |",
        "",
        "Đã kiểm tra 103 manifest HDFS tại `/a2`. Loại 1.410 dòng gồm 1.000 dòng benchmark RSS, "
        "120 dòng pilot C03 lặp lại và 290 dòng thử nghiệm. Namespace `/a2_live` ban đầu trống. "
        "Không cộng lại dữ liệu local đã nhập vào HDFS.",
        "",
        "| Tiến độ | Số lượng |",
        "|---|---:|",
        f"| Dòng đầu vào của ngày đã xác nhận | {number(proc['read_rows'])} |",
        f"| Khóa bài theo ngày đã xử lý | {number(proc['processed_day_keys'])} |",
        f"| Khóa bài theo ngày chưa xử lý | {number(proc['pending_day_keys'])} |",
        f"| Bài duy nhất trong catalog | {number(db.get('catalog'))} |",
        f"| Bài đã phân loại | {number(db.get('filtered'))} |",
        f"| Bài tai nạn, kể cả bản trùng | {number(db.get('accidents'))} |",
        f"| Bài trùng L1 | {number(db.get('duplicates'))} |",
        f"| Bài có bản ghi trích xuất | {number(db.get('extracted'))} |",
        f"| Bài đưa vào L2 | {number(db.get('articles'))} |",
        f"| Bài đã gắn sự kiện / chờ duyệt | {number(db.get('links'))} / {number(db.get('reviews'))} |",
        f"| **Vụ tai nạn Canonical Gold** | **{number(db.get('events'))}** |",
        "",
        "Mỗi ngày đã xác nhận chỉ tính một lần, kể cả khi đối soát lại. "
        + (
            "Revision API có thể đi trước nhóm đã xác nhận."
            if db.get("checkpoint")
            else "Số đếm MongoDB phản ánh snapshot đã commit, có thể đi trước bước xác nhận ngày."
        ),
        "",
        "Chạy `--no-enrich` với nội dung sẵn có. Tin thiếu thân bài có thể bị bỏ sót hoặc thiếu thông tin khi trích xuất.",
        "",
        "## Vận hành",
        "",
        f"- Batch dùng CPU {worker.get('cpu', '—')} và RAM {worker.get('memory', '—')} (đang dùng / giới hạn).",
        f"- Thời gian từ lúc bắt đầu {timedelta(seconds=elapsed) if elapsed is not None else '—'}.",
        *(
            [
                f"- Tốc độ nhóm gần nhất khoảng {db['recent_rate']:.2f} bài mới/giây, tính giữa hai lần ghi nhận checkpoint."
            ]
            if db.get("recent_rate")
            else []
        ),
        f"- Trung bình từ đầu {f'{rate:.2f}' if rate else '—'} khóa bài/giây. "
        f"Dự kiến hoàn tất {proc['estimated_finish_utc'] or 'chưa đủ dữ liệu'}.",
        "- Ước tính dùng các ngày đã xác nhận và thời gian thực trôi qua. Tốc độ có thể thay đổi khi đối soát biên hoặc kho sự kiện lớn hơn.",
        f"- Lượt thử lại {job.get('retries', 0)}. Số lỗi ghi nhận {len(job.get('errors', []))}.",
    ]
    if scan:
        lines.extend(
            [
                "",
                f"Đang kiểm kê {number(scan['files'])} tệp. Đã đọc {number(scan['rows'])} dòng vật lý, "
                f"trong đó {number(scan['valid'])} dòng hợp lệ trước gộp URL. Chưa tính là đã xử lý Batch.",
            ]
        )
    for warning in data["warnings"]:
        lines.append("- " + warning)
    # Raw tracebacks may contain article text, URIs or credentials. Publish only
    # the timestamp and exception type in the tracked report.
    for message in job.get("errors", [])[-3:]:
        match = re.match(r"([0-9T:.+Z-]+) (\w+)", str(message))
        if match:
            lines.append(f"- {match[1]} — {match[2]}. Chi tiết trong status.json trên máy.")
    lines.extend(
        [
            "",
            "Dữ liệu theo ngày và số liệu máy đọc được lưu cục bộ tại "
            "`data_artifacts/phase7/historical_backfill/`.",
            "",
        ]
    )
    return "\n".join(lines)


def checkpoint_speed(current, previous, timestamp):
    if not previous.get("checkpoint"):
        return {}
    if current["revision"] == previous["revision"]:
        return dict(
            observed_at=previous.get("observed_at"), recent_rate=previous.get("recent_rate")
        )
    if not previous.get("observed_at"):
        return dict(observed_at=timestamp)
    seconds = timestamp - previous["observed_at"]
    added = current["catalog"] - previous["catalog"]
    return dict(
        observed_at=timestamp, recent_rate=added / seconds if seconds > 0 and added > 0 else None
    )


def sample(args, db, previous):
    inv, job = (
        (read(ROOT / "inventory.json") or read(ROOT / "inventory.ready.json")),
        read(ROOT / "status.json"),
    )
    warnings = []

    def probe(name, func):
        try:
            return func()
        except Exception as exc:
            warnings.append(f"Không đọc được {name} ({type(exc).__name__}).")
            return {}

    def scan_counts():
        import sqlite3

        with sqlite3.connect(
            (ROOT / "local.sqlite").resolve().as_uri() + "?mode=ro", uri=True
        ) as conn:
            files, rows, valid = conn.execute(
                "SELECT count(*),sum(n),sum(valid) FROM inputs"
            ).fetchone()
        return dict(files=files, rows=rows, valid=valid)

    scan = probe("SQLite", scan_counts) if not inv and (ROOT / "local.sqlite-wal").exists() else {}
    if getattr(args, "checkpoint", False) and job.get("metrics"):
        m = job["metrics"]
        labels = m["labels"]
        accidents = labels.get("accident", 0) + m["duplicates"]
        current = dict(
            checkpoint=True,
            revision=job["revision"],
            catalog=m["silver"],
            filtered=m["silver"] - labels.get("unclassified", 0),
            labels=labels,
            accidents=accidents,
            extracted=accidents,
            duplicates=m["duplicates"],
            links=m["linked"],
            reviews=m["pending"],
            events=m["events"],
            articles=m["linked"] + m["pending"],
        )
        current.update(checkpoint_speed(current, previous, time.time()))
    else:
        current = probe("MongoDB", lambda: gold(db, previous))
    api = probe("Analytics", lambda: api_health(args.api))
    stats = probe("Docker", lambda: resources(args.project, args.worker))
    if api and current and api["revision"] != current["revision"] and not current.get("checkpoint"):
        warnings.append(
            "Revision khác nhau giữa hai lần đọc. Cần kiểm tra lại nếu tình trạng kéo dài."
        )
    now = datetime.now(timezone.utc)
    return dict(
        updated_at=now.isoformat(timespec="seconds"),
        database=db.name,
        legacy_hdfs=LEGACY,
        scan=scan,
        inventory={k: v for k, v in inv.items() if k != "daily"},
        job={k: v for k, v in job.items() if k != "completed"},
        gold=current,
        analytics=api,
        resources=stats,
        warnings=warnings,
        progress=progress(inv, job, now, stats.get("worker_running")),
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true")
    parser.add_argument(
        "--checkpoint",
        action="store_true",
        help="Use the last verified group instead of scanning the full catalog",
    )
    parser.add_argument("--interval", type=int, default=30)
    parser.add_argument("--database", default="phase7_live")
    parser.add_argument("--worker", default="a2-history-v4")
    parser.add_argument("--project", default="a2phase7")
    parser.add_argument("--api", default="http://127.0.0.1:18084")
    parser.add_argument(
        "--mongo", default="mongodb://127.0.0.1:27027/?directConnection=true&replicaSet=a2"
    )
    args = parser.parse_args()
    previous = {}
    with MongoClient(args.mongo, serverSelectionTimeoutMS=4000, socketTimeoutMS=100000) as client:
        while True:
            start = time.monotonic()
            try:
                data = sample(args, client[args.database], previous)
                previous = data["gold"]
                publish(
                    ROOT / "metrics.json", json.dumps(data, ensure_ascii=False, indent=2) + "\n"
                )
                publish(REPORT, markdown(data))
                if args.once or data["job"].get("state") == "complete":
                    return
            except Exception as exc:
                if args.once:
                    raise
                print(
                    datetime.now(timezone.utc).isoformat(),
                    type(exc).__name__,
                    str(exc)[:160],
                    flush=True,
                )
            time.sleep(max(1, args.interval - (time.monotonic() - start)))


if __name__ == "__main__":
    main()
