"""Isolated Phase 1 workload. Run as python -m scripts.phase1_storage CASE ..."""
import argparse
from collections import Counter
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import platform
import statistics
import tempfile
import time

import psutil
import pyarrow

from scripts.phase1_codec import CODECS, encode, decode, layout, overlaps
from scripts.phase02_dataset import DATA, REFERENCE, ROOT, verify
from scripts.phase02_metrics import digest, run_pair

END = datetime.fromisoformat(json.loads((REFERENCE/"config.json").read_bytes())["normal_end"]).astimezone(timezone.utc)
BASE = ("compact", "parquet", 0, 0)
CASES = {
    "local": BASE,
    **{f"hdfs-{n}-rf{rf}": ("compact", "parquet", n, rf) for n, rf in [(1,1),(3,1),(3,2),(3,3)]},
    **{mode: (mode, "parquet", 0, 0) for mode in ("small", "day", "hour")},
    **{fmt: ("compact", fmt, 0, 0) for fmt in ("jsonl", "orc")},
}
clock = time.perf_counter


class Local:
    def __init__(self, path):
        self.path = path

    def write(self, key, data):
        target = self.path/key
        target.parent.mkdir(parents=True, exist_ok=True)
        with target.open("xb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())

    def read(self, key, size=None):
        with (self.path/key).open("rb") as f:
            return f.read(size if size else -1)

    def files(self):
        return sorted(p.relative_to(self.path).as_posix() for p in self.path.rglob("*") if p.is_file())

    def allocated(self):
        if os.name == "nt":
            import ctypes
            get_size = ctypes.windll.kernel32.GetCompressedFileSizeW
            get_size.argtypes = [ctypes.c_wchar_p, ctypes.c_void_p]
            sizes = [get_size(str(p), None) for p in self.path.rglob("*") if p.is_file()]
            return sum(sizes) if min(sizes) >= 0 else None
        return sum(p.stat().st_blocks * 512 for p in self.path.rglob("*") if p.is_file())


def counters():
    d = psutil.disk_io_counters()
    n = psutil.net_io_counters()
    p = psutil.Process().io_counters()
    values = {"host_net_in": n.bytes_recv, "host_net_out": n.bytes_sent,
              "client_read_bytes": p.read_bytes, "client_write_bytes": p.write_bytes}
    if d:
        values.update(host_disk_read=d.read_bytes, host_disk_write=d.write_bytes)
    return values


def selected(rows, start, end):
    return [r for r in rows if start <= r["published_at"] < end]


def limits(hours):
    return tuple(t.isoformat(timespec="microseconds") for t in (END-timedelta(hours=hours), END))


def summary(rows):
    grouped = Counter((r["published_at"][:10], r["article"]["source"]) for r in rows)
    return [(*k, v) for k, v in sorted(grouped.items())]


def trial(case, root, reference, history, news, service_s, resume=None):
    mode, fmt, nodes, rf = CASES[case]
    target = history + news
    expected = digest(target)
    windows = {h: digest(selected(target, *limits(h))) for h in (4, 72)}
    keys = [r["article_key"] for r in target[:10]]

    def init(i):
        temp = tempfile.TemporaryDirectory(prefix="a2-p1-")
        if nodes:
            from scripts.phase1_hdfs import HDFS
            backend = HDFS(nodes, rf)
        else:
            backend = Local(Path(temp.name))
        return dict(temp=temp, store=backend, index=i)

    def prepare(env):
        env["measure"] = {"run": env["index"], "service_start_s": service_s,
                          "case": case, "layout": mode, "format": fmt, "codec": CODECS[fmt],
                          "nodes": nodes, "rf": rf, "utc": datetime.now(timezone.utc).isoformat(),
                          "python": platform.python_version(), "pyarrow": pyarrow.__version__}
        if resume and env["index"] == 1:
            # Resume only a verified prefix of the interrupted historical write.
            files = sorted((resume/"base").glob("*.parquet"))
            if not files or any(not f.stat().st_size for f in files):
                raise ValueError("missing or incomplete checkpoint")
            folder = env["store"].path/"base"
            folder.mkdir()
            for i, (stem, subset) in enumerate(layout(history, "small")):
                if i >= len(files):
                    break
                f = files[i]
                if f.name != stem+".parquet" or decode(f.read_bytes(), fmt) != subset:
                    raise ValueError("history checkpoint mismatch")
                os.link(f, folder/f.name)
            env["measure"]["resumed_files"] = len(files)
            env["measure"]["prefix_span_s"] = files[-1].stat().st_mtime-files[0].stat().st_ctime
            env["measure"]["prefix_start_utc"] = datetime.fromtimestamp(
                files[0].stat().st_ctime, timezone.utc).isoformat()
        if nodes:
            env["baseline"] = env["store"].resources()
        return history

    def process(env, meter):
        s, m = env["store"], env["measure"]
        sizes = {}
        before = counters()
        started = clock()

        def write(batch, tag):
            start = clock()
            total = 0
            for i, (stem, subset) in enumerate(layout(batch, mode)):
                name = f"{tag}/{stem}.{fmt}"
                if tag == "base" and i < m.get("resumed_files", 0):
                    sizes[name] = (s.path/name).stat().st_size
                    total += sizes[name]
                    continue
                data = encode(subset, fmt)
                s.write(name, data)
                sizes[name] = len(data)
                total += len(data)
            return clock()-start, total

        # Separate history bulk load from the incremental measurement.
        m["bulk_s"], m["bulk_bytes"] = write(history, "base")
        batches = []
        for j in range(0, len(news), 300):
            batch = news[j:j+300]
            t, size = write(batch, f"inc{j:05d}")
            batches.append(t)
            meter.record(t*1000, len(batch))
        m.update(append_s=sum(batches), append_batches_s=batches, files=len(sizes),
                 logical_bytes=sum(sizes.values()), median_file_bytes=statistics.median(sizes.values()),
                 max_file_bytes=max(sizes.values()), min_file_bytes=min(sizes.values()))
        m["append_bytes"] = m["logical_bytes"] - m["bulk_bytes"]
        for name, count in (("bulk",len(history)), ("append",len(news))):
            if name == "bulk" and m.get("resumed_files"):
                m["bulk_remaining_s"] = m.pop("bulk_s")
                continue
            m[name+"_rows_s"] = count/m[name+"_s"]
            m[name+"_MB_s"] = m[name+"_bytes"]/1e6/m[name+"_s"]
        start = clock()
        names = s.files()
        m["list_s"] = clock()-start
        if names != sorted(sizes):
            raise ValueError("directory listing mismatch")

        def scan(label, hours=None):
            t = clock()
            active = names if not hours else [key for key in names if overlaps(key, *limits(hours))]
            records = [r for key in active for r in decode(s.read(key), fmt)]
            if hours:
                records = selected(records, *limits(hours))
            elapsed = clock()-t
            nbytes = sum(sizes[k] for k in active)
            m.update({label+"_s": elapsed, label+"_files": len(active), label+"_bytes": nbytes,
                      label+"_rows": len(records), label+"_MB_s": nbytes/1e6/elapsed,
                      label+"_rows_s": len(records)/elapsed})
            if digest(records) != (windows[hours] if hours else expected):
                raise ValueError(label+" integrity mismatch")
            return records

        records = scan("full")
        scan("stream", 4)
        scan("batch", 72)
        start = clock()
        for key in names:
            if not s.read(key, 1):
                raise ValueError("empty file")
        m["open_s"] = clock()-start
        start = clock()
        grouped = summary(records)
        lookup = sorted(r["id"] for r in records if r["article_key"] in keys)
        m["in_memory_query_s"] = clock()-start
        if grouped != summary(target) or lookup != sorted(r["id"] for r in target if r["article_key"] in keys):
            raise ValueError("aggregation mismatch")
        env["rows"] = records
        m["integrity"] = True
        m["workload_s"] = clock()-started
        m.update({k: v-before[k] for k, v in counters().items() if k in before})
        env["sizes"] = sizes

    def outputs(env):
        # Fault injection is deliberately outside normal processing time.
        if nodes:
            end = env["store"].resources()
            m = env["measure"]
            m.update({k: v-env["baseline"][k] for k,v in end.items()})
            m["cluster_memory_end"] = end["cluster_memory"]
            m.update(env["store"].replication(env["sizes"]))
            m.update(env["store"].fault(expected, fmt))
        else:
            env["measure"]["allocated_bytes"] = env["store"].allocated()
        return env["rows"]

    def cleanup(env):
        if "measure" in env:
            (root/f"{case}-{env['index']}.json").write_text(
                json.dumps(env["measure"], indent=2, allow_nan=False), encoding="utf8")
        env["temp"].cleanup()
        if nodes:
            env["store"].close()

    pair = run_pair(technology=case, scenario="storage", manifest=reference/"manifest.json",
                    config=reference/"config.json", expected=len(news), initialize=init,
                    prepare=prepare, process=process, outputs=outputs, storage=lambda env: env["temp"].name,
                    cleanup=cleanup, report=root/f"{case}.json")
    print(case, [(r["status"],r.get("error"),round(r["metrics"].get("processing_s",0),3))
                 for r in pair["runs"]], flush=True)
    if not pair["valid"]:
        raise ValueError(case+" invalid")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cases", nargs="+", choices=list(CASES))
    parser.add_argument("--results", type=Path, default=ROOT/"docs/benchmark/phase_1/raw")
    parser.add_argument("--resume-small", type=Path, help="existing partial history folder for small run 1 only")
    args = parser.parse_args()
    if args.resume_small:
        if args.cases != ["small"]:
            parser.error("resume is only available for small")
        report = args.results/"small.json"
        if report.stat().st_size or (args.results/"small-1.json").exists():
            parser.error("resume requires interrupted first run with empty report")
        report.rename(args.results/"interrupted-small.empty")
    args.results.mkdir(parents=True, exist_ok=True)
    verify(DATA)
    def load(name):
        with (DATA/(name+".jsonl")).open(encoding="utf8") as f:
            return [json.loads(line) for line in f]
    past, news = load("history"), load("normal")
    for codec in CODECS:
        if decode(encode(past[:1],codec),codec) != past[:1]:
            raise ValueError("codec mismatch")
    for case in args.cases:
        if (args.results/f"{case}.json").exists():
            raise FileExistsError(case)
        start = clock()
        if CASES[case][2]:
            from scripts.phase1_hdfs import ensure
            ensure(CASES[case][2])
        trial(case, args.results, REFERENCE, past, news, clock()-start, args.resume_small)


if __name__ == "__main__":
    main()
