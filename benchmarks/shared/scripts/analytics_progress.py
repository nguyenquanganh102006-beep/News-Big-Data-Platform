"""Read the v3 analytics checkpoints without importing any candidate engine."""
from collections import Counter
import csv
from datetime import datetime, timezone, timedelta
import json
from pathlib import Path
import re
import time

TZ = timezone(timedelta(hours=7))
NAMES = {"AN0":"MongoDB", "AN1":"Parquet + Polars", "AN2":"DuckDB", "AN3":"ClickHouse"}
LABELS = {"catalog":"Kiểm tra 31 mục và AQ8", "cold":"Truy vấn đầu tiên",
          "warm":"Truy vấn nóng", "mixed":"Dashboard đồng thời", "scale":"Mở rộng dữ liệu",
          "sync":"Đồng bộ tăng dần", "read_write":"Đọc và ghi", "refresh":"Nạp lại"}
STAGES = {"WAITING_FOR_EXECUTION":"Chờ tài nguyên hoặc điều kiện chạy",
          "WAITING_FOR_APPROVAL":"Chờ duyệt", "FAILED":"Lỗi", "STOPPED":"Đã dừng",
          "prepare":"Chuẩn bị Docker", "check-local":"Kiểm tra Polars và DuckDB",
          "correctness":"Đang kiểm tra B0", "pilot":"Đang chạy pilot",
          "forecast":"Đang dự báo", "summary":"Đang tổng hợp"}
for size in "SML":
    STAGES["dataset-"+size] = "Chuẩn bị tập "+size
    STAGES["check-"+size] = "Kiểm tra tập "+size


def _json(path):
    try:
        return json.loads(path.read_bytes())
    except (OSError, ValueError):
        return {}


def _tail(path):
    if not path:
        return []
    try:
        with path.open("rb") as stream:
            stream.seek(max(0,path.stat().st_size-4096))
            return stream.read().decode("utf8",errors="replace").strip().splitlines()
    except OSError:
        return []


def _dataset_rows(root, logs):
    for size in "SML":
        part = Path() if size=="S" else Path("v3/e2e")
        path = root/"data_artifacts/phase6/datasets"/part/size/"manifest.json"
        meta = _json(path)
        expected = _json(root/"phase6/datasets/manifests"/part/(size+".json"))
        counts = meta.get("rows",{})
        fields = " | ".join(f"{counts[k]:,}".replace(",",".") if k in counts else "—"
                            for k in ("events","articles","catalog"))
        if not meta:
            check = "Chưa công bố"
        elif meta!=expected:
            check = "Lệch manifest"
        elif any("verified" in s for s in _tail(logs.get("check-"+size))):
            check = "Đã kiểm tra"
        else:
            check = "Đã tạo, chờ kiểm tra"
        yield f"| {size} | {fields} | {check} |"


def phase6_progress(root: Path) -> tuple[str,str,str]:
    chain = root/"data_artifacts/phase6_chain"
    marker = chain/"progress.md"
    if not marker.exists():
        return "Chưa chạy","Chưa có phiên","## Phase 6 · Analytics\n\nChưa có phiên."
    header = marker.read_text(encoding="utf-8-sig").splitlines()
    if len(header)<5 or not re.fullmatch(r"# Phase 6 · [A-Za-z0-9_-]{1,64}",header[0]):
        return "Chờ dữ liệu","Thiếu trạng thái","## Phase 6 · Analytics\n\nChờ bộ điều phối."
    name, stage, detail = header[0].split()[-1],header[2],header[4]
    folder = root/"data_artifacts/phase6/bench"/name
    logs = {}
    for path in sorted(chain.glob(name+"-*.log")):
        parts=path.stem[len(name)+1:].split("-",1)
        if len(parts)==2 and parts[0].isdigit():
            logs[parts[1]]=path
    last = max(logs.values(),default=None)
    activity = folder/"progress.json"
    current = _json(activity)
    active_key=current.get("key","")
    if active_key.partition("-")[2].partition("-")[0] not in NAMES:
        active_key=""
    stamp=max(p.stat().st_mtime for p in (marker,last,activity) if p and p.exists())
    status=STAGES.get(stage,stage)
    if stage=="WAITING_FOR_EXECUTION" and "Phase 5 ·" in detail:
        status="Chờ Phase 5"
    if active_key.startswith(("official-","stress-")) and not (
        stage in ("FAILED","STOPPED","WAITING_FOR_EXECUTION") and marker.stat().st_mtime >= activity.stat().st_mtime
    ):
        status="Đang đo" if current.get("state")=="BENCHMARK_RUNNING" else "Gián đoạn"
    if stage not in ("FAILED","STOPPED","WAITING_FOR_APPROVAL") and time.time()-stamp>300:
        status="Chưa có tín hiệu mới trong 5 phút"
    matrix=root/"phase6/reports/matrix_v3.csv"
    with matrix.open(encoding="utf-8-sig",newline="") as f:
        cells=[r for r in csv.DictReader(f) if r["engine"] in NAMES and r["stage"]!="stress"]
    total, passed, failures = Counter(), Counter(), Counter()
    last_state=current.get("state","")
    for row in cells:
        for rep in range(1,int(row["repetitions"])+1):
            key=row["cell"]+"-"+str(rep)
            path=folder/key
            record=_json(path/"passed.json")
            ok=record.get("status")=="PASS" and record.get("run_key")==key and record.get("correctness") is True
            if key==active_key and ok:
                last_state="Đã đạt"
            for group in (row["stage"], (row["engine"],row["stage"]),row["cell"]):
                total[group]+=1
                passed[group]+=int(ok)
            if path.is_dir():
                failures[row["engine"]]+=sum(1 for p in path.glob("*.json") if p.name!="passed.json"
                                            and _json(p).get("status")=="FAIL")
                failures[row["engine"]]+=sum(1 for _ in path.glob("*.timeout"))
    def ratio(group):
        return f"{passed[group]}/{total[group]}"
    if total["official"] and passed["official"]==total["official"]:
        status="Đã đo đủ lượt chính thức"
    summary=f"B0 {ratio('correctness')} · pilot {ratio('pilot')} · chính thức {ratio('official')}"
    automatic=passed["correctness"]+passed["pilot"]
    planned=total["correctness"]+total["pilot"]
    complete=automatic==planned and planned>0
    if complete and stage=="WAITING_FOR_APPROVAL" and not passed["official"] and not active_key.startswith(("official-","stress-")):
        status="Đã xong B0 và pilot, chờ duyệt vòng chính thức"
    remaining="" if complete else f", còn {planned-automatic} lượt trước khi lập dự báo"
    update=datetime.fromtimestamp(stamp,TZ)
    out=["## Phase 6 · Analytics","",f"**{status}** · phiên `{name}` · cập nhật {update:%H:%M:%S %d/%m/%Y} (giờ Việt Nam)",
         "",f"Vòng tự động đạt **{automatic}/{planned}** lượt{remaining}.",
         "",f"**{summary}**. Lỗi và timeout đã ghi nhận **{sum(failures.values())}**."]
    if active_key:
        out.append(f"\nLượt gần nhất `{active_key}` · {last_state}.")
    if stage in ("FAILED","STOPPED","WAITING_FOR_EXECUTION"):
        out.append("\nThông báo điều phối · "+detail.replace("|","/")[:280])
    if last:
        if stage=="WAITING_FOR_EXECUTION" and "Phase 5 ·" not in detail:
            step=last.stem[len(name)+1:].split("-",1)[1]
            out.append("\nBước gần nhất · "+STAGES.get(step,step))
        out.append(f"\nLog gần nhất · `{last.name}`")
        for line in reversed(_tail(last)):
            if line.startswith("Phase5 ") and "RSS" in line and ", " in line:
                out.append("\nTài nguyên tại lần kiểm tra · "+line.split(", ",1)[-1])
                break
        if stage=="FAILED":
            error=next((m.group() for line in reversed(_tail(last))
                        if (m:=re.match(r"[\w.]+(?:Error|Exception)",line))),None)
            if error:
                out.append("\nLoại lỗi · "+error)
    out.extend(["","### Dữ liệu v3","","| Tập | Vụ | Bài Gold | Dòng Silver | Trạng thái |",
                "|---|---:|---:|---:|---|",*_dataset_rows(root,logs),"","### Từng công nghệ","",
                "| Công nghệ | B0 | Pilot | Chính thức | Lỗi / timeout |","|---|---:|---:|---:|---:|"])
    for k,v in NAMES.items():
        counts=" | ".join(ratio((k,s)) for s in ("correctness","pilot","official"))
        out.append(f"| {k} · {v} | {counts} | {failures[k]} |")
    out.extend(["","### Tiến độ từng kịch bản","","| Kịch bản | Tập | Người dùng | "+" | ".join(NAMES)+" |",
                "|---|---|---:|"+"---:|"*len(NAMES)])
    scenarios={}
    for r in cells:
        desc=("Pilot · " if r["stage"]=="pilot" else "")+r["group"]+" · "+LABELS[r["scenario"]]
        scenarios.setdefault((desc,r["size"],r["users"]),{})[r["engine"]]=ratio(r["cell"])
    for (desc,size,users),counts in scenarios.items():
        out.append(f"| {desc} | {size} | {users} | "+" | ".join(counts.get(k,"—") for k in NAMES)+" |")
    out.extend(["","B2 trên S kiêm mốc B4. B7 của AN0 chỉ đo khởi tạo. Không cộng stress XL và các bước làm nóng.",
                "","### Dự kiến hoàn thành",""])
    eta=_json(folder/"forecast-v3.json").get("official_hours")
    if eta is not None and complete:
        out.append(f"Pilot dự báo khoảng {eta:.2f} giờ cho toàn bộ vòng chính thức, chưa tính thời gian chờ và thử lại.")
    elif complete:
        out.append("Đã đủ lượt B0 và pilot. Chờ kết quả dự báo thời lượng vòng chính thức.")
    else:
        out.append(f"Chờ đủ {total['correctness']} lượt B0 và {total['pilot']} lượt pilot để dự báo thời lượng vòng chính thức.")
    out.append("Bộ điều phối tự chạy đến hết pilot và lập báo cáo. Vòng chính thức cần chủ dự án duyệt.")
    return status,summary,"\n".join(out)
