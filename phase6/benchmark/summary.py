"""Summarize immutable attempts. Only successful non-warmup performance trials feed charts."""
import argparse
from collections import defaultdict
import csv
from html import escape
import json
from pathlib import Path
from statistics import fmean

from . import monitor, resume
from .workloads import CONFIG

DIMS = ("engine","stage","scenario","users","size","scope")
RUN = ("run_id","run_key",*DIMS,"rep","status")
UNITS = {
    "latency": ("p95_ms", "Mean of run P95 (ms)"),
    "throughput": ("success_qps","Successful requests/s"),
    "resources": ("peak_ram_mib","Mean peak measured RAM (MiB)"),
    "scaling": ("p95_ms","Scaling • mean of run P95 (ms)"),
    "freshness": ("sync_ms","Mean synchronization time (ms)"),
}


def active_key(key):
    """Filter per-run files, including aborted runs with only a host log."""
    stage, _, rest = key.partition("-")
    engine = rest.partition("-")[0]
    # Legacy keys need not contain a stage or engine.
    return stage not in CONFIG["rounds"] or not engine.startswith("AN") or engine in CONFIG["engines"]


def attempts(folder):
    seen = set()
    for path in sorted(folder.glob("*/*.json")):
        if path.name=="passed.json" or not active_key(path.parent.name):
            continue
        row = json.loads(path.read_bytes())
        if row["engine"] not in CONFIG["engines"]:
            continue
        if (row["run_key"]!=path.parent.name or row["run_id"]!=path.stem or
                row["status"] not in ("PASS","FAIL")):
            raise ValueError(f"Unexpected evidence in {path}")
        if row["status"]=="PASS":
            if row["run_key"] in seen:
                raise ValueError(f"Duplicate successful run in {path}")
            seen.add(row["run_key"])
        yield row


def flatten(obj, prefix=""):
    for key,value in obj.items():
        if isinstance(value,dict):
            yield from flatten(value,prefix+key+".")
        elif not isinstance(value,list):
            yield prefix+key,value


def collect(rows):
    runs, queries, updates = [], [], []
    groups = defaultdict(list)
    for row in rows:
        ids = {k:row[k] for k in RUN}
        metrics = row.get("metrics") or {}
        resources = row.get("resources") or {}
        metadata = {k:v for k,v in row.items() if k not in
                    ("samples","updates","metrics","per_query","resources","plans")}
        run = {**ids,**dict(flatten(metadata)),**metrics,**dict(flatten(resources))}
        stack = row.get("stack")
        if stack:
            # Retain old process counters under their own namespace.
            for k in resources:
                if k in run:
                    run["client_"+k]=run.pop(k)
            run.update(peak_ram_mib=stack["stack_peak_bytes"]/2**20,
                       avg_ram_mib=stack["stack_avg_bytes"]/2**20,
                       cpu_seconds=stack["cpu_seconds"],average_cores=stack["average_cores"],
                       cpu_s_per_request=stack["cpu_seconds"]/metrics["successful"]
                           if metrics.get("successful") and row["scenario"] not in ("sync","read_write","refresh","catalog") else None,
                       resource_scope="stack")
        else:
            run["resource_scope"]="client_only" if resources else "missing"
        if metrics.get("requests"):
            run["timeout_rate"]=metrics["timeouts"]/metrics["requests"]
            run["error_rate"]=(metrics["errors"]-metrics["timeouts"])/metrics["requests"]
        by_query = defaultdict(list)
        for sample in row.get("samples",[]):
            by_query[sample["qid"]].append(sample)
        for qid,samples in sorted(by_query.items()):
            # For mixed traces this is the QID contribution to total QPS.
            query = monitor.summary(samples,metrics.get("seconds"),CONFIG["min_p99_samples"])
            queries.append({**ids,"qid":qid,**query})
        changes = row.get("updates") or []
        for i,update in enumerate(changes):
            updates.append({**ids,"step":i+1,**dict(flatten(update))})
        visible = [c["sync_ms"] for c in changes if c.get("sync_ms") is not None]
        run["sync_ms"] = fmean(visible) if visible else None
        run["sync_p95_ms"] = monitor.percentile(visible,.95)
        lag=[c["visibility_ms"] for c in changes if c.get("visibility_ms") is not None]
        run["visibility_p95_ms"]=monitor.percentile(lag,.95)
        if row["scenario"]=="read_write" and metrics.get("successful") and changes and all("stale_responses" in c for c in changes):
            run["stale_rate"]=sum(c["stale_responses"] for c in changes)/metrics["successful"]
        runs.append(run)
        if row["rep"]>0 and row["stage"]!="correctness":
            groups[tuple(row[k] for k in DIMS)].append(run)
    stability = []
    for group, trials in sorted(groups.items()):
        valid = [r for r in trials if r["status"]=="PASS"]
        cell = dict(zip(DIMS,group))
        required = CONFIG["rounds"][cell["stage"]]["repetitions"]
        reps = {r["rep"] for r in valid}
        if len(reps)!=len(valid):
            raise ValueError("Conflicting successful repetitions")
        cell.update(valid=len(valid),failures=len(trials)-len(valid),required=required,
                    complete=reps==set(range(1,required+1)))
        for name in ("p50_ms","p95_ms","p99_ms","mean_ms","tail_ratio","success_qps","qps",
                     "average_cores","cpu_seconds","peak_ram_mib","sync_ms","visibility_p95_ms",
                     "timeout_rate","error_rate","stale_rate","cpu_s_per_request"):
            values = [r[name] for r in valid if r.get(name) is not None]
            if values and len(values)==len(valid):
                cell[name] = fmean(values)
                cell[name+"_cv"] = monitor.variation(values)
        stability.append(cell)
    return runs, queries, updates, stability


def table(path, rows, fallback):
    fields = list(dict.fromkeys(key for r in rows for key in r)) or list(fallback)
    with path.open("w",encoding="utf8",newline="") as out:
        writer = csv.DictWriter(out,fieldnames=fields,lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def chart(path, title, pairs):
    height = len(pairs)*24+54
    scale = max(v for _,v in pairs) or 1
    doc = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1000 {height}" font-family="Arial" font-size="14">',
           '<rect width="100%" height="100%" fill="white"/>',
           f'<text x="12" y="23" font-size="17">{escape(title)}</text>']
    for i,(label,value) in enumerate(pairs):
        y = i*24+49
        doc.append(f'<text x="12" y="{y}">{escape(label)}</text>'
                   f'<rect x="394" y="{y-13}" width="{480*value/scale:.3f}" height="14" fill="#0e7490"/>'
                   f'<text x="886" y="{y}">{value:.5g}</text>')
    path.write_text("\n".join(doc+["</svg>"])+"\n",encoding="utf8")


def render(folder):
    folder = Path(folder)
    runs, queries, updates, stability = collect(attempts(folder))
    if not runs:
        raise ValueError("No attempts recorded")
    out = folder/"summary"
    out.mkdir(exist_ok=True)
    host=[]
    for log in sorted(folder.glob("*/host-*.log")):
        if not active_key(log.parent.name):
            continue
        trial=json.loads(log.read_bytes())
        trial.pop("points",None)
        host.append(dict(file=log.name,**dict(flatten(trial))))
    if host or (out/"stack.csv").exists():
        table(out/"stack.csv",host,("run_key","file"))
    table(out/"runs.csv",runs,RUN)
    table(out/"queries.csv",queries,(*RUN,"qid"))
    table(out/"updates.csv",updates,(*RUN,"step","action","sync_ms"))
    table(out/"stability.csv",stability,DIMS)
    failures = sum(r["status"]=="FAIL" for r in runs)
    lines = [f"# Phase 6 · {folder.name}", "",
             f"{len(runs)} lượt lưu, gồm {failures} lượt lỗi. "
             f"{sum(r['complete'] for r in stability)}/{len(stability)} ô đã bắt đầu có đủ lượt đo đạt.", "",
             "[Lượt đo](runs.csv) · [Theo query](queries.csv) · [Cập nhật](updates.csv) · [Biến thiên](stability.csv)", "",
             "CSV ghi số yêu cầu làm nóng và giữ cả lượt lỗi. Biểu đồ chỉ gồm ô đủ lượt đạt, loại warm-up và vòng correctness. "
             "Mỗi thanh ghi engine, vòng, kịch bản, số client, tập và phạm vi. So sánh trong cùng điều kiện. "
             "RAM v3 là đỉnh quan sát đồng thời của toàn stack. Dữ liệu cũ chỉ có client được ghi nhãn riêng. QPS của từng query dùng mẫu số là thời gian cả lượt. "
             "CV là độ lệch chuẩn tổng thể chia trung bình. "
             f"Chỉ báo P99 khi có từ {CONFIG['min_p99_samples']} mẫu thành công trên từng phép thống kê.", ""]
    units=UNITS.copy()
    if any(r.get("visibility_p95_ms") is not None for r in stability):
        units["freshness"]=("visibility_p95_ms","Mean P95 commit to verified visibility (ms)")
    for name,(key,title) in units.items():
        pairs = [(" · ".join(str(r[k]) for k in DIMS),r[key]) for r in stability
                 if r["complete"] and r.get(key) is not None and (name!="scaling" or r["scenario"] in ("warm","scale"))]
        if pairs:
            chart(out/(name+".svg"),title,pairs)
            lines.append(f"![{title}]({name}.svg)")
    (out/"report.md").write_text("\n".join(lines)+"\n",encoding="utf8")
    return out


if __name__=="__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--session",required=True)
    print(render(resume.session(parser.parse_args().session)))
