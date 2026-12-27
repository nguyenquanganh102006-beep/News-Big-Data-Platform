"""Capture actual execution limits and pin the immutable replay sequences."""
from hashlib import sha256
import json
import os
from pathlib import Path
import platform
import shutil

from phase3.v2.a2.plans import HERE, suite, GRIDS
from phase3.v2.a2.run import quota,digest,CG


def main():
    data = Path("/work/extended.json").read_bytes()
    corpus = json.loads(data)
    corpus["edges"] = json.loads(Path("/work/a2edges.json").read_bytes())
    mem = {k:int(v.strip().split()[0]) for k,v in
           [line.split(":") for line in Path("/proc/meminfo").read_text().splitlines()]
           if k in ("MemAvailable","MemTotal","SwapFree","SwapTotal")}
    manifest = dict(corpus_sha256=sha256(data).hexdigest(),configs=GRIDS,cpu=quota(),
                    logical=len(os.sched_getaffinity(0)),meminfo_kib=mem,
                    cgroup={k:(CG/k).read_text().strip() for k in
                            ("cpu.max","memory.max","memory.swap.max","memory.events","cpu.stat")},
                    python=platform.python_version(),free_bytes=shutil.disk_usage("/work").free,
                    stream_window_hours=4,batch_window_hours=72,batch_interval_hours=24,drain_seconds=600,official=[],pilot=[])
    for size in (0,50,400,800,5000,20000):
        stats = json.loads((Path("/work/a2ref")/str(size)/"stats.json").read_bytes())
        if stats["articles"]!=size or stats["quarantined"]:
            raise RuntimeError("invalid initial state")
    from a2.processing import version
    if version()!=json.loads(Path("/work/a2-settings.json").read_bytes())[0]:
        raise RuntimeError("processing version drift")
    pilot = {r["article_key"] for r in corpus["pilot"]}
    for mode in ("official","pilot"):
        for plan in suite(mode):
            rows = [corpus[plan["source"]][i] for i in plan["indices"]]
            keys = [r["article_key"] for r in rows]
            if mode=="official" and set(keys).intersection(pilot):
                raise RuntimeError("pilot leakage")
            if plan["benchmark_id"] in ("B2","B7") and len(set(keys))!=plan["count"]:
                raise RuntimeError("repeated keys")
            manifest[mode].append(dict(plan,sequence_hash=digest(keys),payload_hash=digest(rows)))
    assert sum(15 if p["benchmark_id"]=="B0" else 10 for p in manifest["official"])==265
    dest = HERE/"reports/manifest.json"
    dest.parent.mkdir(exist_ok=True)
    if not dest.exists():
        dest.write_text(json.dumps(manifest,indent=2)+"\n")
    else:
        previous = json.loads(dest.read_bytes())
        for key in ("official","pilot","corpus_sha256"):
            if previous[key]!=manifest[key]:
                raise ValueError("manifest drift")
    print(mem,manifest["cgroup"],manifest["free_bytes"])


if __name__=="__main__":
    main()
