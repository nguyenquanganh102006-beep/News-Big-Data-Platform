"""Host-only Phase 5 summary. Reads official and correctness attempts, never pilots."""
import argparse
from collections import defaultdict
import csv
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import re
from statistics import fmean, median, stdev

from .plans import Job, PROFILES, suite

HERE = Path(__file__).resolve().parent
LABELS = (
    "Q1 · Thông lượng gửi được xác nhận",
    "Q2 · Thông lượng đọc và xác nhận",
    "Q3 · Độ trễ đến khi nhận và xác nhận",
    "Q3 · Thông lượng và độ trễ P99",
    "Q4 · Số bản tin chờ theo thời gian",
    "Q5 · Mở rộng số consumer",
    "Q3 stress · Chi phí CPU và RAM",
    "Q6 · Thời gian phục hồi",
    "Q0 và Q6 · Độ tin cậy",
)


def flatten(values, prefix=""):
    for name, v in values.items():
        k = prefix + name
        if isinstance(v, dict):
            yield from flatten(v, k + ".")
        elif v is None or isinstance(v, bool) or isinstance(v, (int, float)) and math.isfinite(v):
            yield k, v


def attempts(folder):
    """Latest attempt per job wins even if it failed. Keep retry history for audit."""
    if not folder.is_dir():
        raise FileNotFoundError(folder)
    rows = []
    for mode in ("correctness", "official"):
        for file in sorted(folder.glob(f"*/{mode}/*.json")):
            data = json.loads(file.read_bytes())
            c = data["config"]
            label = c["broker"] + "-" + c["profile"]
            if label != file.parents[1].name or c["profile"] not in PROFILES[c["broker"]]:
                raise ValueError(f"Unexpected profile at {file}")
            job = Job(**data["job"])
            if (job.family=="Q0") != (mode=="correctness"):
                raise ValueError(f"Unexpected mode at {file}")
            rows.append(dict(data, path=file.relative_to(folder).as_posix(), label=label,
                             identity=(label,job), job=job,
                             when=datetime.fromisoformat(data["timestamp"])))
    rows.sort(key=lambda r:(r["when"],r["path"]))
    latest = {r["identity"]:r for r in rows}
    for r in rows:
        r["latest"] = latest[r["identity"]] is r
    return rows


def summarize(rows):
    latest = [r for r in rows if r["latest"]]
    grouped = defaultdict(list)
    gates = {}
    for label in sorted({r["label"] for r in latest}):
        runs = {r["job"]:r for r in latest if r["label"]==label}
        q0 = [j.size for j in suite("correctness", {}) if j in runs and runs[j]["passed"] is True]
        configs = {(r.get("signature"),json.dumps(r["config"],sort_keys=True)) for r in runs.values()}
        if any(r["isolation"]!="OFFICIAL_ISOLATED" for r in runs.values() if r["job"].family!="Q0"):
            raise ValueError("non-isolated performance results")
        config = next(iter(runs.values()))["config"]
        expected = set(suite("official",config)) if config.get("consumers") and config.get("producers") else set()
        gates[label] = dict(q0=",".join(q0), consistent=len(configs)==1,
                            passed=sum(r["passed"] is True for j,r in runs.items() if j.family!="Q0"),
                            expected=len(expected) or None,
                            complete=len(q0)==3 and len(configs)==1 and bool(expected)
                            and {j for j in runs if j.family!="Q0"}==expected
                            and all(r["passed"] is True for r in runs.values()))
        for job,r in runs.items():
            if job.repeat:
                grouped[label,job.family,job.case,job.size,job.count,job.readers,job.writers].append(r)
    summary = []
    for fields, series in sorted(grouped.items()):
        label, family, case, size, count, readers, writers = fields
        wanted = 1 if family=="Q0" else 2 if family=="Q6" else 3
        good = [r for r in series if r["passed"] is True]
        gate = gates[label]
        warm = Job(family,case,size,count,0,readers,writers)
        warmed = family in ("Q0","Q6") or any(
            r["identity"]==(label,warm) and r["passed"] is True for r in latest)
        valid = (warmed and gate["q0"]=="S,M,L" and gate["consistent"]
                 and len(series)==wanted and {r["job"].repeat for r in good}==set(range(1,wanted+1)))
        values = [measurements(r) for r in good]
        stats = {}
        for name in sorted({k for v in values for k in v}):
            xs = [v[name] for v in values if v.get(name) is not None]
            if len(xs)==wanted and valid:
                stats[name] = dict(mean=fmean(xs),median=median(xs),min=min(xs),max=max(xs),
                                   sd=stdev(xs) if wanted>1 else None)
        summary.append(dict(label=label,family=family,case=case,size=size,count=count,
                            readers=readers,writers=writers,n=len(good),expected=wanted,
                            failed=len(series)-len(good),valid=valid,stats=stats))
    bases = {r["label"]:r["stats"]["acked_s"]["mean"] for r in summary
             if r["case"]=="scale" and r["readers"]==1 and "acked_s" in r["stats"]}
    for r in summary:
        r["speedup"] = r["efficiency"] = None
        if r["case"]=="scale" and bases.get(r["label"]) and "acked_s" in r["stats"]:
            r["speedup"] = r["stats"]["acked_s"]["mean"]/bases[r["label"]]
            r["efficiency"] = r["speedup"]/r["readers"]
    return gates, summary


def measurements(row):
    return (dict(flatten(row.get("metrics") or {})) | dict(flatten(row.get("resources") or {}))
            | {k:row.get(k) for k in ("prepare_s","wall_s")})


def write_csv(path, rows, fields):
    with path.open("x", encoding="utf-8-sig", newline="") as f:
        writer = csv.DictWriter(f,fieldnames=fields)
        writer.writeheader()
        for row in rows:
            writer.writerow({k:"N/A" if row.get(k) is None else row[k] for k in fields})


def charts(out, summary, latest):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    labels = sorted({r["label"] for r in latest})
    colors = dict(zip(labels,plt.get_cmap("tab10").colors))
    def get(r,name):
        return r["stats"].get(name,{}).get("mean")
    def bars(ax, data, field, unit, convert=1):
        groups = sorted({r["case"] for r in data})
        width = .84/max(1,len(labels))
        for i,label in enumerate(labels):
            pairs = [(groups.index(r["case"])+(i-(len(labels)-1)/2)*width,get(r,field)/convert)
                     for r in data if r["label"]==label and get(r,field) is not None]
            if pairs:
                ax.bar(*zip(*pairs),width=width,color=colors[label],label=label)
        ax.set_xticks(range(len(groups)),groups)
        ax.set_ylabel(unit)

    for number,title in enumerate(LABELS,1):
        fig,axes = plt.subplots(2 if number in (2,3,7) else 1,1,
                                figsize=(12,8 if number in (2,3,7) else 5),squeeze=False)
        axes = list(axes[:,0])
        ax = axes[0]
        fig.suptitle(title,fontsize=15)
        valid = [r for r in summary if r["valid"]]
        q3 = [r for r in valid if r["family"]=="Q3"]
        if number==1:
            bars(ax,[r for r in valid if r["family"]=="Q1"],"published_s","Bản tin/s")
        elif number==2:
            for a,k in zip(axes,("delivered_s","acked_s")):
                bars(a,[r for r in valid if r["family"]=="Q2"],k,k+" (bản tin/s)")
        elif number==3:
            for a,k in zip(axes,("delivery_ms","ack_ms")):
                for label in labels:
                    cases = sorted({r["case"] for r in q3})
                    for p,marker in (("p95","o"),("p99","x")):
                        key = k+"."+p
                        pts = [(cases.index(r["case"]),get(r,key)) for r in q3
                               if r["label"]==label and get(r,key) is not None]
                        if pts:
                            a.scatter(*zip(*pts),color=colors[label],marker=marker,label=label+" "+p)
                    a.set_xticks(range(len(cases)),cases)
                    a.set_ylabel(k+" (ms)")
        elif number==4:
            for label in labels:
                pairs = [(get(r,"acked_s"),get(r,"ack_ms.p99")) for r in q3
                         if r["label"]==label and get(r,"acked_s") is not None and get(r,"ack_ms.p99") is not None]
                if pairs:
                    ax.scatter(*zip(*pairs),label=label,color=colors[label])
            ax.set(xlabel="Đã xác nhận (bản tin/s)",ylabel="P99 đến xác nhận (ms)")
        elif number==5:
            ok = {r["label"] for r in valid if r["family"]=="Q4"}
            for r in latest:
                j = r["job"]
                points = (r.get("metrics") or {}).get("backlog")
                if r["label"] in ok and j.family=="Q4" and j.repeat and points:
                    ax.step(*zip(*points),where="post",alpha=.7,color=colors[r["label"]],
                            label=r["label"] if j.repeat==1 else None)
            ax.set(xlabel="Thời gian (s)",ylabel="Bản tin")
        elif number==6:
            for label in labels:
                points = sorted((r["readers"],get(r,"acked_s")) for r in valid
                                if r["label"]==label and r["case"]=="scale" and get(r,"acked_s") is not None)
                if points:
                    ax.plot(*zip(*points),"o-",color=colors[label],label=label)
            ax.set(xlabel="Consumer",ylabel="Đã xác nhận (bản tin/s)",xticks=[1,2,4,8])
        elif number==7:
            stress = [r for r in q3 if r["case"]=="stress"]
            bars(ax,stress,"cpu_per_1k","Giây CPU / 1.000 bản tin")
            bars(axes[1],stress,"memory_peak_bytes","RAM đỉnh (MiB)",1024**2)
        elif number==8:
            bars(ax,[r for r in valid if r["family"]=="Q6"],"recovery_s","Giây")
        else:
            checks = [r for r in latest if r["job"].family in ("Q0","Q6")]
            for i,label in enumerate(labels):
                for k,family in enumerate(("Q0","Q6")):
                    group = [r for r in checks if r["label"]==label and r["job"].family==family]
                    if group:
                        passed = sum(r["passed"] is True for r in group)
                        ax.bar(i+.35*k,passed,.32,color="#008780",label="Đạt" if not i and not k else None)
                        ax.bar(i+.35*k,len(group)-passed,.32,bottom=passed,color="#bc3333",
                               label="Lỗi" if not i and not k else None)
                        ax.text(i+.35*k,len(group)+.1,family,ha="center")
            ax.set_xticks(range(len(labels)),labels,rotation=15)
            ax.set_ylabel("Số lượt mới nhất")
            ax.margins(y=.20)
        for a in axes:
            if not a.has_data():
                a.text(.5,.5,"N/A · Chưa đủ lượt hợp lệ",ha="center",transform=a.transAxes)
            elif a.get_legend_handles_labels()[0]:
                a.legend(loc="upper left",bbox_to_anchor=(1,1),fontsize=8)
            a.grid(axis="y",alpha=.2)
        fig.tight_layout()
        fig.savefig(out/f"{number:02}.png",dpi=110)
        plt.close(fig)


def render(session,root=HERE):
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}",session):
        raise ValueError("Invalid session")
    rows = attempts(root/"results"/session)
    if not rows:
        raise ValueError("No official or correctness results")
    gates, summary = summarize(rows)
    out = root/"reports"/session/datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    out.mkdir(parents=True)
    raw = []
    for r in rows:
        raw.append(dict(label=r["label"],**r["job"].data(),timestamp=r["timestamp"],
                        latest=r["latest"],passed=r["passed"],path=r["path"])
                   | measurements(r))
    write_csv(out/"attempts.csv",raw,list(dict.fromkeys(k for r in raw for k in r)))
    fields = [k for k in summary[0] if k!="stats"] if summary else ["label"]
    long = [{k:r[k] for k in fields}|dict(metric=name,**stats) for r in summary
            for name,stats in (r["stats"] or {"N/A":{}}).items()]
    write_csv(out/"summary.csv",long,fields+["metric","mean","median","min","max","sd"])
    charts(out,summary,[r for r in rows if r["latest"]])
    lines = [f"# Phase 5 · {session}","","| Cấu hình | Q0 đạt | Official đạt, gồm khởi động | Đủ bộ |",
             "|---|---|---:|---|"]
    for label,g in gates.items():
        state = "Đủ" if g["complete"] else "Thiếu hoặc lỗi" if g["consistent"] else "Lệch cấu hình"
        lines.append(f"| {label} | {g['q0'] or '—'} | {g['passed']}/{g['expected'] or 'N/A'} | {state} |")
    lines += ["", "Chỉ tổng hợp nhóm đã qua Q0 S, M, L, đủ khởi động và ba lượt đo, hoặc hai lượt Q6. "
              "Mỗi công việc dùng lần thử mới nhất kể cả khi lỗi. Không gộp profile. "
              "Biểu đồ dùng trung bình từng lượt, kể cả phân vị độ trễ. Đồ thị backlog giữ từng lượt riêng. "
              "N/A biểu thị thiếu số đo. Chưa kết luận về lựa chọn kiến trúc hay tích hợp A2.",
              "", "[Lịch sử từng lần thử](attempts.csv) · [Thống kê từng nhóm](summary.csv)",
              "", "## Lượt lỗi", ""]
    lines.extend([f"- `{r['path']}` ({'mới nhất' if r['latest'] else 'đã thử lại'})"
                  for r in rows if not r["passed"]] or ["Không có lượt lỗi."])
    for n,title in enumerate(LABELS,1):
        lines += ["",f"![{title}]({n:02}.png)"]
    (out/"report.md").write_text("\n".join(lines)+"\n",encoding="utf8")
    return out


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--session",required=True)
    print(render(parser.parse_args().session))
