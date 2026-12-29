from .guard import protect, check


def main():
    protect()
    check()
    from . import inventory, geo, layers, time_kpi, reference, membership, report
    from pathlib import Path
    import polars as pl
    paths = [inventory.ROOT/p for p in ["reports/figures","reports/tables","results/feasibility",
                                          "results/expected_queries","data","config"]]
    for p in paths:
        p.mkdir(parents=True,exist_ok=True)
    frames,m = inventory.read()
    e,a,l,r,x,y = frames.values()
    base = reference.validate(e,a,l,r)
    audit = inventory.audit(frames)
    check()
    features, audit_layers = layers.run(e,a,l)
    m.update(audit_layers)
    m["assets"] = {s:inventory.checksum(Path(s)) for s in
                   ("src/config/map_boundaries/manifest.json","src/config/geonames_admin1.json")}
    features.update(time_kpi.run(e,a,l))
    features.update(membership.run(e,a,l,r,y,x))
    check()
    features.update(geo.run(e,a,l,figures=paths[0]))
    h,detail = reference.search(e,a,l)
    features.update(h)
    assert set(features)=={k for group in report.GROUPS.values() for k in group.split()}
    trace = reference.updates(e,a,l)
    check()
    local = Path("data_artifacts/phase6")
    local.mkdir(exist_ok=True)
    (local/"detail.json").write_text(inventory.encode(detail),encoding="utf8")
    # Cross dimensions retain event grain.
    by = e.with_columns(pl.col("first_published_at").dt.strftime("%Y-%m").alias("month"),
            pl.struct("total_fatalities","total_injuries").map_elements(
            lambda x: time_kpi.classify(*x.values()),return_dtype=pl.String).alias("severity"))
    cross = by.group_by("month","country","severity").agg(
            pl.col("event_id").n_unique().alias("events")).sort("month","country","severity").to_dicts()
    assert sum(row["events"] for row in cross)==len(e)
    report.write(paths,m,audit,features,base,cross,trace)


if __name__ == "__main__":
    main()
