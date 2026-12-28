"""Produce the new reference overlay. Leave all v1 evidence untouched."""
from phase6.guard import protect, check
from . import ROOT, VERSION, OVERRIDES, LEGACY, _read, expected

DEFERRED = {
    "B3":dict(status="DEFERRED",required=False,reason="Thiếu timestamp xảy ra có bằng chứng.",
              enable="Có giờ xảy ra, độ chính xác và múi giờ địa phương đã xác minh."),
    "C7":dict(status="DEFERRED",required=False,reason="Chưa có tọa độ hiện trường đã xác minh.",
              enable="Có tọa độ, bằng chứng, độ chính xác và kiểm định điểm hiện trường.")
}
ACCESS = {
    "AQ7.G3": ("mixed",["raw_silver","gold"]),
    "AQ7.I1": ("mixed",["bronze_rollup","raw_silver","gold"]),
    "AQ7.I2": ("rollup",["bronze_rollup"]),
    "AQ4.G1": ("mixed",["raw_silver","gold"]),
    "AQ4.G2": ("raw",["raw_silver"]),
    "AQ5.F1": ("mixed",["raw_silver","gold"]),
    "AQ5.F2": ("mixed",["raw_silver","gold"]),
    "AQ0": ("mixed",["raw_silver","gold","snapshot_manifest"]),
}


def main():
    protect()
    check()
    from phase6 import inventory, validation, report
    from . import calendar, updates
    validation.verify()
    frames,m = inventory.read()
    frozen = _read(ROOT.parent/"data/manifest.json")
    if (m["checksum"],m["publication"]) != (frozen["checksum"],frozen["publication"]):
        raise ValueError("Reference S drift")
    check()
    rows = {"AQ2.A5":calendar.compare(frames["events"],m["publication"])}
    rows["AQ8"] = [dict(action=action,**updates.summarize(current))
                   for action,current in updates.transitions(frames)]
    if rows["AQ8"][9]|{"action":"replay"} != rows["AQ8"][10]:
        raise ValueError("Non-idempotent update")
    check()
    queries = _read(ROOT.parent/"config/queries.json")
    checks = _read(LEGACY/"checksums.json")
    destination = ROOT/"expected_queries"
    destination.mkdir(parents=True,exist_ok=True)
    for qid,q in queries.items():
        kind,inputs = ACCESS.get(qid,("gold",["gold"]))
        q.update(reference_version=VERSION,input_type=kind,inputs=inputs,
                 result=("expected_queries/" if qid in OVERRIDES else "../results/expected_queries/")+qid+".json")
        if qid in OVERRIDES:
            checks[qid]=dict(rows=len(rows[qid]),sha256=inventory.digest(rows[qid]))
            q.update(output=report.schema(rows[qid]),expected=checks[qid])
            report.save(destination/(qid+".json"),rows[qid])
    queries["AQ2.A5"].update(
        params=dict(watermark=m["publication"],timezone=calendar.DASHBOARD_TZ,modes=list(calendar.MODES)),
        operations="Two last closed periods and equal elapsed windows by day, ISO week and month",
        semantics="UTC instants [start,end), calendar in named timezone. Count distinct active days. Unknown sums and zero-base percent are NULL.")
    queries["AQ8"].update(
        name="Cập nhật hình chiếu Gold",source="Isolated Gold serving copy + controlled write fixture",
        dependencies="Locked Gold and A2 aggregate_members",features=["A1","A2","A3","B1","C1","F1","F3","H3"],
        operations="Apply ordered update, compare full state aggregates after each commit",
        columns="events.*, articles.*, links.*",params=dict(actions=list(updates.ACTIONS),version=VERSION),
        semantics="Latest known field with A2 conflict rules, one serving projection, replay must be idempotent.")
    report.save(ROOT/"deferred.json",DEFERRED)
    report.save(ROOT/"queries.json",queries)
    report.save(destination/"checksums.json",checks)
    for qid, spec in queries.items():
        if spec["output"]!=report.schema(expected(qid)):
            raise ValueError("Schema drift "+qid)
    print(len(queries),"queries verified",len(rows["AQ8"]),"updates",len(rows["AQ2.A5"]),"comparisons")


if __name__=="__main__":
    main()
