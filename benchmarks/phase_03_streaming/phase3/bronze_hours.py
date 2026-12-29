"""Recount actual capture times on the locked Phase 2 inventory, no news bodies."""
from pathlib import Path
import json
from hashlib import sha256
import duckdb

OUT = Path(__file__).parent/"reports"
SOURCE = Path("data_artifacts/p2dataset/index.parquet")


def main():
    reference = json.loads((OUT/"dataset_profile.json").read_bytes())["bronze_phase2"]
    with duckdb.connect() as db:
        db.execute("SET threads=1; SET memory_limit='900MB'; SET preserve_insertion_order=false")
        db.read_parquet(str(SOURCE)).create_view("raw")
        result = db.execute("""SELECT count(*) observations, count(*) filter(tl>0 and u is not null) AS "valid",
          count(distinct u) filter(tl>0) urls, count(*) filter(cap is null) missing_capture FROM raw""")
        fields = dict(zip([c[0] for c in result.description],result.fetchone()))
        if any(fields[k]!=reference[k] for k in ("observations","valid","urls")):
            raise ValueError("inventory changed")
        db.execute("""CREATE TABLE captures AS SELECT date_trunc('hour',cap) AS h,
                  count(*) AS arrivals,count(distinct u) filter(tl>0) AS unique_valid,
                  count(distinct fileid) AS files FROM raw WHERE cap IS NOT NULL GROUP BY 1""")
        db.execute("""CREATE TABLE hours AS WITH edges AS (SELECT unnest(generate_series(
            min(h),max(h),interval '1 hour')) AS h FROM captures)
            SELECT h AS hour_vietnam, coalesce(arrivals,0) AS arrivals,
                   coalesce(unique_valid,0) AS unique_valid, coalesce(files,0) AS files,
                   sum(coalesce(arrivals,0)) OVER(ORDER BY h ROWS BETWEEN 23 PRECEDING AND CURRENT ROW)
                     AS observations_24h
            FROM edges LEFT JOIN captures USING(h) ORDER BY h""")
        db.execute("""CREATE TABLE batches AS SELECT sha256(fileid) file_hash, min(cap) first_capture_vn,
           max(cap) last_capture_vn,count(*) AS observations,count(distinct u) filter(tl>0) unique_valid
           FROM raw GROUP BY fileid ORDER BY first_capture_vn,file_hash""")
        for table in ("hours","batches"):
            db.execute(f"COPY {table} TO '{(OUT/('bronze_'+table+'.csv')).as_posix()}' (HEADER)")
        for name,field,src in (("hourly","arrivals","hours"),("active_hours","arrivals","captures"),
                               ("per_file","observations","batches"),("rolling","observations_24h","hours")):
            n,qs,peak = db.execute(f"SELECT count(*),quantile_cont({field},[.5,.95,.99]),max({field}) FROM {src}").fetchone()
            fields[name] = dict(n=n,p50=qs[0],p95=qs[1],p99=qs[2],maximum=peak)
        fields["threshold_hours"] = {rate:db.execute("SELECT count(*) FROM hours WHERE arrivals>=?",[rate]).fetchone()[0]
                                     for rate in (3600,18000,36000)}
        fields["inventory_hash"] = sha256(SOURCE.read_bytes()).hexdigest()
        print(fields)
        (OUT/"bronze_hours.json").write_text(json.dumps(fields,indent=2)+"\n")


if __name__=="__main__":
    main()
