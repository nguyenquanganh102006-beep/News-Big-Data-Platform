"""Render a Git-friendly snapshot from recorded outcomes and live heartbeat."""
from collections import Counter
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path

from scripts.phase2_scale import LOADS, ENGINES, DEST, load_runs, classify


def render(folder=DEST):
    rows = load_runs(folder)
    counts = Counter()
    table = []
    now = datetime.now(timezone(timedelta(hours=7)))
    progress = folder/"progress.json"
    active = None
    if progress.exists() and now.timestamp()-progress.stat().st_mtime < 120:
        try:
            live = json.loads(progress.read_bytes())
            active = live["workload"], live["engine"], live["run"]
        except FileNotFoundError:
            pass
    for name, title in LOADS.items():
        ref = rows.get((name, "B0", 1))
        if ref and not ref.get("ok"):
            ref = None
        n = (ref or {}).get("rows", {}).get("content_dedup")
        cells = []
        for engine in ENGINES:
            values = []
            for i in (1, 2):
                key = name, engine, i
                r = rows.get(key)
                if not r:
                    values.append("Đang chạy" if key == active else "Chờ")
                    continue
                status = classify(r, ref)
                counts[status] += 1
                text = f'{r["seconds"]:.2f}'.replace(".", ",") if status=="ok" else status.upper()
                values.append(f"[{text}](v2/raw/{engine}-{name}-{i}.json)")
            cells.append(" / ".join(values))
        table.append(f"| {title} | {n or '—'} | " + " | ".join(cells)+" |")
    total = len(rows)
    other = total-counts["ok"]-counts["oom"]
    lines = ["# Tiến độ Phase 2 · Batch A2", "",
             f'Cập nhật lúc {now:%H:%M:%S ngày %d/%m/%Y} (UTC+7).',
             "", f'**V2 đã ghi nhận {total}/32 lượt ({total/32:.1%}).** '
             f'{counts["ok"]} lượt khớp B0 lần 1 cùng tải, {counts["oom"]} lượt hết RAM, '
             f'{other} lượt lỗi khác hoặc chưa xác minh. Còn {32-total} lượt chưa có kết quả.', "",
             "| Tải | Bài khử trùng | B0 | B1 | B2 | B3 |", "|---|---:|---|---|---|---|", *table, "",
             "Mỗi ô ghi lượt 1 / lượt 2 theo giây xử lý, chưa cộng khởi tạo. Nhấn vào số để mở JSON. "
             "OOM là hết bộ nhớ dưới hạn mức 5 GiB. Lượt lỗi vẫn được tính vào tiến độ. "
             "Kết luận so sánh cần đủ hai lượt hợp lệ và hai lượt B0 khớp nhau.", "",
             "B0 dùng Python và Polars. B1 dùng bốn tiến trình worker. B2 dùng Spark local[4]. "
             "B3 dùng Hadoop MapReduce cục bộ với bốn mapper và một reducer.", "",
             "## Mốc bàn giao", "",
             "- [x] [Vòng gốc](report.md) đủ 16/16 lượt, lưu riêng.",
             "- [x] [Kiểm kê Bronze](workload.md) và [khóa bốn bộ đầu vào](extended/manifest.json).",
             "- [x] Dựng bốn trạng thái sau Streaming, chỉ chạy Batch khi đo."]
    for name, title in LOADS.items():
        done = sum(k[0] == name for k in rows)
        lines.append(f"- [{'x' if done==8 else ' '}] {title} đã ghi nhận {done}/8 lượt.")
    for file, text in [("correctness.md","Đối chiếu kết quả"), ("summary.csv","Tổng hợp CSV"),
                       ("scale.png","Biểu đồ quy mô"), ("report.md","Báo cáo và lựa chọn công nghệ")]:
        ready = total == 32 and (folder/file).exists()
        label = f"[{text}](v2/{file})" if ready else text
        lines.append(f"- [{'x' if ready else ' '}] {label}.")
    if (folder/"retries.md").exists():
        lines += ["", "## Thử lại các lượt hết RAM", "",
                  "[Kết quả riêng theo mức RAM](v2/retries.md). Giữ nguyên 32 lượt chính thức.", ""]
        for sub, title in (("retry", "5 GiB"), ("retry6", "6 GiB"), ("unlimited", "Không đặt trần RAM riêng")):
            trials = load_runs(folder/sub)
            passed = sum(classify(r, rows[k[0], "B0", 1]) == "ok" for k,r in trials.items())
            lines.append(f"- {title} có {passed}/{len(trials)} lượt khớp B0.")
    lines += ["", "Tạo lại từ thư mục gốc bằng `python -m scripts.phase2_progress`. "
              "Tệp trên GitHub phản ánh lần push gần nhất."]
    (folder.parent/"progress.md").write_text("\n".join(lines)+"\n", encoding="utf8")


if __name__ == "__main__":
    render()
