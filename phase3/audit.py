"""Read-only Stage A audit. From the Windows repository root run python -m phase3.audit."""
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import platform
from statistics import mean
import subprocess
import sys

REPORTS = Path("phase3/reports")
P2 = Path("docs/benchmark/phase_2")


def read(path):
    return json.loads(path.read_bytes())


def sha(path):
    h = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def write(file, payload):
    file.write_text(json.dumps(payload, indent=2, sort_keys=True, ensure_ascii=False) + "\n",
                    encoding="utf8", newline="\n")


def run(*args):
    return subprocess.check_output(args, encoding="utf8", stderr=subprocess.STDOUT).strip()


def distribution(seq):
    values = sorted(seq)
    if not values:
        return None
    def q(p):
        ix = (len(values)-1)*p
        lo = int(ix)
        return values[lo]+(ix-lo)*(values[min(lo+1,len(values)-1)]-values[lo])
    return dict(n=len(values), mean=mean(values), min=values[0], max=values[-1],
                p50=q(.50), p95=q(.95), p99=q(.99) if len(values) >= 100 else None)


def profile(rows):
    from phase3.dataset import encode
    captured = sorted(datetime.fromisoformat(r["captured_at"]) for r in rows)
    pubs = sorted(r["published_at"] for r in rows)
    gaps = [(r-l).total_seconds() for l,r in zip(captured,captured[1:])]
    times = [v.isoformat() for v in captured]
    buckets = Counter(t.replace(minute=t.minute//5*5,second=0,microsecond=0) for t in captured)
    return dict(rows=len(rows), keys=len({r["article_key"] for r in rows}),
                urls=len({r["url_id"] for r in rows}), languages=Counter(r["language"] for r in rows),
                sources=len({r["article"]["source"] for r in rows}),
                publication_utc=[pubs[0],pubs[-1]], crawl_utc=[times[0],times[-1]],
                published_day=Counter(t[:10] for t in pubs), published_hour=Counter(t[:13] for t in pubs),
                crawl_day=Counter(t[:10] for t in times), crawl_hour=Counter(t[:13] for t in times),
                interarrival_s=distribution(gaps), simultaneous_pairs=gaps.count(0),
                crawl_5min_nonempty=distribution(buckets.values()),
                file_sizes_rows=distribution(Counter(r["id"].rsplit(":",1)[0] for r in rows).values()),
                payload_bytes=distribution(len(encode(r["article"]))-1 for r in rows),
                jsonl_bytes=sum(len(encode(r)) for r in rows))


def inside():
    import duckdb
    import importlib.metadata as md
    from phase3.dataset import select, encode
    result = {}
    for name in ("normal","stress","high","extreme"):
        path = Path("/base")/name
        with duckdb.connect(str(path/"canonical.duckdb"),read_only=True) as db:
            histogram = db.execute("""SELECT n,count(*) FROM
                (SELECT event_id,count(*) n FROM canonical_event_articles GROUP BY 1)
                GROUP BY 1 ORDER BY 1""").fetchall()
            candidate_counts = [n for n, in db.execute("""SELECT json_array_length(score_details,'$.scores')
                FROM canonical_event_articles UNION ALL SELECT json_array_length(decision_details,'$.scores')
                FROM canonical_match_reviews WHERE status='pending'""").fetchall()]
            n_articles = db.execute("SELECT count(*) FROM canonical_articles").fetchone()[0]
            if None in candidate_counts or len(candidate_counts)!=n_articles:
                raise ValueError("inconsistent scoring evidence")
            result[name] = dict(history_canonical_articles=n_articles,
                                history_events=sum(n for _,n in histogram),
                                history_event_members_histogram=dict(histogram),
                                history_scored_candidates_per_article=distribution(candidate_counts),
                                state_bytes={f.name: f.stat().st_size if f.is_file() else
                                    sum(p.stat().st_size for p in f.rglob("*") if p.is_file())
                                    for f in path.iterdir()})
    c = select()
    times = sorted(datetime.fromisoformat(r["captured_at"]) for r in c["stream"])
    result["phase3"] = dict(groups={k:profile(v) for k,v in c.items()},
                             main_history=profile(c["history"][-400:]),
                             small_history=profile(c["history"][-50:]),
                             corpus_sha256=hashlib.sha256(encode(c)).hexdigest(),
                             corpus_bytes=len(encode(c)),
                             capture_order=sorted(range(len(c["stream"])), key=lambda i:c["stream"][i]["captured_at"]),
                             captured_offset_s=[(t-times[0]).total_seconds() for t in times])
    print(json.dumps(dict(dataset=result, software=dict(
        python=platform.python_version(), os=platform.platform(), java=run("java","-version"),
        cpu_max=Path("/sys/fs/cgroup/cpu.max").read_text().strip(),
        memory_max=int(Path("/sys/fs/cgroup/memory.max").read_text()),
        packages={p.name:p.version for p in md.distributions()}))))


def environment():
    def ps(query):
        return json.loads(run("powershell","-NoProfile","-Command",query+" | ConvertTo-Json -Compress"))
    hardware = ps("Get-CimInstance Win32_Processor | Select-Object Name,NumberOfCores,NumberOfLogicalProcessors")
    vm = json.loads(run("docker","info","--format","{{json .}}"))
    return dict(host_cpu=hardware, host_os=platform.platform(), host_python=platform.python_version(),
                host_ram_bytes=int(ps("Get-CimInstance Win32_ComputerSystem | Select-Object -ExpandProperty TotalPhysicalMemory")),
                disks=ps("Get-PhysicalDisk | Select-Object MediaType,BusType,Size"),
                gpu_enabled=False, git_commit=run("git","rev-parse","HEAD"),
                docker=dict(version=vm["ServerVersion"], cpus=vm["NCPU"], memory_bytes=vm["MemTotal"],
                            client=run("docker","version","--format","{{.Client.Version}}"),
                            running=[json.loads(s) for s in run("docker","ps","--format",
                            '{"service":{{json .Names}},"image":{{json .Image}}}').splitlines()]))


def main():
    REPORTS.mkdir(exist_ok=True, parents=True)
    stamp = datetime.now(timezone.utc).isoformat()
    env = environment()
    env["audit_utc"] = stamp
    img = os.getenv("P3_IMAGE","a2p3")
    env["image"] = img
    env["image_id"] = run("docker","image","inspect",img,"--format","{{.Id}}")
    output = run("docker","compose","-f","phase3/compose.yaml","run","--rm","-T","--no-deps",
                 "processor","python","-m","phase3.audit","--inside")
    info = json.loads(output.splitlines()[-1])
    env["processor"] = info["software"]
    write(REPORTS/"environment.json", env)
    data = info["dataset"]
    data["audit_utc"] = stamp
    data["bronze_phase2"] = read(P2/"extended/inventory.json")
    data["embedding_width"] = read(next(Path("data/models/fastembed").rglob("config.json")))["hidden_size"]
    manifest = read(P2/"extended/manifest.json")
    data["splits"] = {}
    for name,meta in manifest["splits"].items():
        path = Path("data_artifacts/phase_0_2")/(name+".jsonl")
        digest = sha(path)
        if digest != meta["sha256"]:
            raise ValueError(name + " checksum differs from Phase 2")
        data["splits"][name] = dict(bytes=path.stat().st_size,sha256=digest,
                                    rows=meta["rows"],keys=meta["article_keys"],sources=len(meta["sources"]))
    for name in manifest["workloads"]:
        data[name]["phase2_ingestion"] = read(P2/(name+".json"))
        data[name]["phase2_batch_final"] = read(P2/"v2/raw"/("B0-"+name+"-1.json"))["audit"]["counts"]
    write(REPORTS/"dataset_profile.json", data)


if __name__=="__main__":
    if "--inside" in sys.argv:
        inside()
    else:
        main()
