"""Build the machine-readable contract and the two linked reports."""
import csv
import json
from collections import Counter
from pathlib import Path
from html import escape
from .inventory import digest, encode, RUN

GROUPS = {
    "AQ1":"A1 A2 A3 A4 E2 E4", "AQ2":"A5 B1 B2 B3 B4 B6",
    "AQ3":"C1 C2 C3 C4 C5 C7", "AQ4":"G1 G2", "AQ5":"F1 F2 F3 F4 H3",
    "AQ6":"H1 H2", "AQ7":"G3 I1 I2",
}
REF = "../phase6/"
PARAMS = {
    "A5":"as_of=2026-12-01 UTC", "B1":"reported|occurred × day/week/month/quarter/year",
    "B2":"reported|occurred × day/week/month/quarter/year", "B6":"VN, Tết và Quốc khánh 2026",
    "C1":"top_k=all", "C2":"admin level", "C3":"admin level", "C4":"world, ADM1",
    "C5":"GeoNames 15000", "C7":"verified coordinates, grid resolution (conditional)",
    "G1":"source|language|all", "G2":"source|language|month", "F1":"source, month",
    "I2":"hour|day|week|month", "B3":"UTC hour (conditional)"
}


def save(path, data):
    path.write_text(json.dumps(data,indent=2,ensure_ascii=False,sort_keys=True,default=str,allow_nan=False)
                    +"\n",encoding="utf8")


def csvfile(path, rows):
    with path.open("w",encoding="utf8",newline="") as f:
        writer = csv.DictWriter(f,fieldnames=list(rows[0]),lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def schema(rows):
    return {k:"|".join(sorted({type(row.get(k)).__name__ for row in rows}))
            for k in sorted(set().union(*(row.keys() for row in rows)))}


def scores(k, r):
    eligible,total=r["eligible"],r["total"]
    ok = r["status"]!="BLOCKED"
    local = k in "A1 A2 A3 A4 E2 H1 H2 H3 C1 B1 B2 G2 F1".split()
    return {
        "coverage":[2 if eligible==total and eligible else int(eligible>0),f"{eligible}/{total}"],
        "correctness":[2 if r["status"]=="READY" else int(ok),r["rules"] if r["status"]=="READY" else r["limits"]],
        "value":[2 if ok else 0,r["insight"]],
        "replay":[2,"Đã chạy lại được phép tính hoặc kiểm tra đầu vào theo manifest và SHA-256."],
        "incremental":[(2 if local else 1) if ok else 0,
            ("Trừ bản cũ và thêm bản mới theo khóa." if local else "Tính lại nhóm liên quan khi thành viên hoặc mẫu số đổi.")
            if ok else "Thiếu dữ liệu để cập nhật."],
    }


def chart(path, title, pairs):
    height=65+27*len(pairs)
    doc=[f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 820 {height}" font-family="Arial" font-size="14">',
         '<rect width="100%" height="100%" fill="#f6f9fc"/>',
         f'<text x="20" y="28" font-size="18" fill="#12334b">{escape(title)}</text>']
    peak=max(v for _,v in pairs) or 1
    for i,(label,v) in enumerate(pairs):
        y=60+27*i
        doc.append(f'<text x="20" y="{y}">{escape(label)}</text><rect x="252" y="{y-13}" width="{v/peak*472:.1f}" height="15" rx="3" fill="#087f83"/><text x="742" y="{y}">{v}</text>')
    path.write_text("\n".join(doc+["</svg>"])+"\n",encoding="utf8")


def write(paths,m,audit,features,base,cross,trace):
    figures,tables,output,expected,data,config=paths
    save(data/"manifest.json",m)
    csvfile(tables/"quality.csv",audit)
    stats=Counter(r["status"] for r in features.values())
    summary=[]
    catalog={}
    results={}
    sections=[]
    lines=[]
    def query(qid, feature_ids, rows, name,source,fields,params,ops,rules,status="READY"):
        results[qid]=dict(rows=len(rows),sha256=digest(rows))
        save(expected/(qid+".json"),rows)
        catalog[qid]=dict(features=feature_ids,name=name,source=source,columns=fields,params=params,
            operations=ops,output=schema(rows),status=status,required=status!="BLOCKED",
            semantics=rules,expected=results[qid],result=qid+".json",
            order="action sequence" if qid=="AQ8" else "ID ASC" if qid.endswith("H1") else "first_published_at DESC, event_id ASC" if qid.endswith("H2") else "canonical JSON row multiset",
            pagination="offset,limit" if qid.endswith("H1") else "offset=0,limit=10" if qid.endswith("H2") else "all",
            validation="strict types, integer exact, float 1e-9, null distinct, UTC, distinct event_id",
            dependencies="fixed manifest + "+source,
            null_time="Missing remains NULL, counts use explicit denominators. UTC publication, incident_date local calendar.")
    query("AQ0",list(sorted(features)),[base|dict(checksum=m["checksum"],schema_hash=digest(m["schemas"]))],
          "Khóa và toàn vẹn","Silver + Gold","article_key, event_id, status, article_count","snapshot_id",
          "Compare checksums, membership and pending partition","Mỗi bài thuộc đúng một tập.")
    query("AQ4.cross",["B1","C1","E2"],cross,"Số vụ theo tháng đăng đầu, nước và mức thương vong",
          "canonical","first_published_at, country, total_fatalities, total_injuries, event_id","month, all",
          "GROUP BY month UTC, country, E2. COUNT DISTINCT event_id","Tổng mọi ô bằng A1.")
    query("AQ8",["A1","F1","F3","H3"],trace["steps"],"Chuyển trạng thái thành viên",
          "copy of canonical links","source, article_key, event_id",{k:v for k,v in trace.items() if k!="steps"},
          "Hold out second ID, insert, edit source, merge into first, reassign one article, delete second",
          "Chỉ kiểm tra thay đổi tập thành viên và nguồn trên bản sao. Không tính lại thương vong.")
    for k,r in sorted(features.items()):
        group,=[g for g,ids in GROUPS.items() if k in ids.split()]
        qid=group+"."+k
        rows=r["rows"]
        params=PARAMS.get(k,"snapshot, all")
        if k=="H1":
            params=[{n:v for n,v in row.items() if n in ("term","offset","limit","fold")} for row in rows]
        if k=="H2":
            params=[row["params"] for row in rows]
        if k=="H3":
            params=rows[0]["event_id"]
        query(qid,[k],rows,r["name"],r["source"],r["fields"],params,r["operations"],r["rules"],r["status"])
        catalog[qid]["question"]=r["question"]
        if k=="H3":
            catalog[qid]["local_schema"]=dict(event=m["schemas"]["events"],
                members=["article_key, source, title, url, published_at UTC, decision, evidence_json, verified?, review_reasons[]"])
        if k=="B3":
            catalog[qid]["conditional_output"]={"hour":"int","interval":"str","events":"int"}
        if k=="C7":
            catalog[qid]["conditional_output"]={"cell_id":"str","events":"int","precision":"str"}
        points=scores(k,r)
        n,t=r["eligible"],r["total"]
        assert 0<=n<=t
        score=sum(v for v,_ in points.values())
        summary.append(dict(id=k,name=r["name"],status=r["status"],eligible=n,total=t,missing=t-n,
                            coverage=n/t if t else None,score=score,query=qid))
        save(output/(k+".json"),dict(**{a:b for a,b in r.items() if a!="rows"},
            dataset=m["bronze"]["snapshot"] if k=="I2" else RUN,score=points,
            result="../expected_queries/"+qid+".json",missing=t-n,coverage=n/t if t else None))
        url=REF+"results/expected_queries/"+qid+".json"
        lines.append(f"| {k} · {r['name']} | {r['status']} | {n}/{t} | {score} | [{qid}]({url}) |")
        explanation="\n".join(f"- {key} {v}/2 · {why}" for key,(v,why) in points.items())
        sections.append(f"""### {k} · {r['name']} · {r['status']}

{r['question']} **{r['insight']}**

Nguồn {r['source']} · {m['bronze']['snapshot'] if k=='I2' else RUN}. Trường cần đối chiếu trong [schema](../phase6/data/manifest.json) và [kiểm kê](../phase6/reports/tables/quality.csv) gồm {r['fields']}. {r['rules']}

**{n}/{t} ({n/t:.1%})** đủ điều kiện, {t-n} ngoài phạm vi hoặc thiếu. [Bảng kết quả]({url}) · [Độ phủ](../phase6/reports/figures/coverage.svg).

Giới hạn · {r['limits']} Cải thiện · {r['improve']}

{explanation}""")
    csvfile(tables/"features.csv",summary)
    save(config/"queries.json",catalog)
    save(expected/"checksums.json",results)
    chart(figures/"coverage.svg","Tỷ lệ đủ điều kiện theo mẫu số từng chức năng (%)",
          [(s["id"]+" · "+s["name"][:23],round(100*s["coverage"],1)) for s in summary])
    chart(figures/"months.svg","Số vụ theo tháng đăng đầu UTC · 2026 · Tháng 12 chưa kết thúc",
          [(r["start"][:7],r["events"]) for r in features["B1"]["rows"]
           if r["grain"]=="month" and r["axis"]=="reported" and r["start"].startswith("2026")])
    for k in ["A4","E2","C1"]:
        chart(figures/(k+".svg"),features[k]["name"]+" · số vụ",[(r.get("country",r.get("group"))[:30],r["events"])
              for r in features[k]["rows"]])
    chart(figures/"F4.svg","Vụ nhiều bài theo khoảng đưa tin (giờ)",
          [(r["hours_bin"],r["events"]) for r in features["F4"]["rows"] if r["group"]!="all" and r["hours_bin"]])
    head=Path("phase6/feasibility.md").read_text(encoding="utf8")
    Path("docs/phase6_0_feasibility_report.md").write_text(head.replace("{{future}}",str(m["silver_after_snapshot"]))+"\n"+"\n".join(lines)+"\n\n"+
        "\n\n".join(sections)+"\n",encoding="utf8")
    print(stats, len(catalog), "queries including diagnostic checks")
