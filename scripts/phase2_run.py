"""One clean container per run. Never connect to the live journal or dashboard."""
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile
import threading
import time
import traceback

import psutil
from a2 import metrics
from a2.config import atomic_json
from scripts.phase2_correctness import audit
from scripts.phase2_engines import Engine
from scripts.phase2_features import Pool, WORKERS
from scripts.phase2_instrument import install, breakdown
from scripts.phase2_state import ROOT, OUT, inputs, history, make, fingerprint, end
from scripts.phase2_storage import Store

DEST = OUT/"v2" if WORKERS == 4 else OUT
if os.getenv("PHASE2_RETRY") == "1":
    DEST = DEST/{"max":"unlimited","6":"retry6","5":"retry"}[os.getenv("PHASE2_RAM","5")]
CG = Path("/sys/fs/cgroup")


def counters():
    net = psutil.net_io_counters()
    io = [x.split("=") for line in (CG/"io.stat").read_text().splitlines() for x in line.split()[1:]]
    return dict(cpu_s=int((CG/"cpu.stat").read_text().split()[1])/1e6,
                rx_bytes=net.bytes_recv, tx_bytes=net.bytes_sent,
                disk_read_bytes=sum(int(v) for k, v in io if k == "rbytes"),
                disk_write_bytes=sum(int(v) for k, v in io if k == "wbytes"))


class Monitor:
    def __init__(self, result):
        self.result = result
        self.stop = threading.Event()
        self.peak = self.temp = 0
        self.started = self.progress = None
        self.thread = threading.Thread(target=self.sample, daemon=True)
        self.thread.start()

    def sample(self):
        while not self.stop.is_set():
            stat = dict(line.split() for line in (CG/"memory.stat").read_text().splitlines())
            self.peak = max(self.peak, int((CG/"memory.current").read_text())-int(stat["inactive_file"]))
            size = 0
            for path in Path("/tmp").rglob("*"):
                try:
                    if path.is_file():
                        size += path.stat().st_size
                except FileNotFoundError:
                    pass
            self.temp = max(self.temp, size)
            if self.started and not self.progress and time.perf_counter()-self.started >= 600:
                self.progress = dict(seconds=time.perf_counter()-self.started, finished_stages=dict(self.m.rows))
                print("600 s", self.progress)
            if self.started and WORKERS == 4 and time.perf_counter() - getattr(self,"last",0)>3:
                self.last = time.perf_counter()
                self.result["partial"] = dict(seconds=self.last-self.started, peak_bytes=self.peak,
                    temp_bytes=self.temp, completed=dict(self.m.seconds), rows=dict(self.m.rows))
                atomic_json(DEST/"progress.json", self.result)
            self.stop.wait(.2)

    def finish(self, start, seconds):
        self.stop.set()
        self.thread.join()
        delta = {k: v-start[k] for k, v in counters().items()}
        return dict(delta, peak_bytes=self.peak, temp_bytes=self.temp,
                    cpu_pct=100*delta["cpu_s"]/(4*seconds))


def attempt(name, engine, run, result):
    start = time.perf_counter()
    info = json.loads((OUT/(name+".json")).read_text())
    with tempfile.TemporaryDirectory(dir=ROOT) as tmp:
        path = Path(tmp)/"copy"
        shutil.copytree(ROOT/name, path)
        result["snapshot"] = fingerprint(path)
        assert result["snapshot"] == info["sha256"]
        rt = make(path, name)
        assert rt.version == info["version"] and rt.annotations
        store = Store(engine)
        try:
            if WORKERS == 4:
                result.update(config="v2", hdfs=store.base, new_keys=info["new_keys"])
                atomic_json(DEST/"progress.json", result)
            store.seed(rt.settings, inputs(history(name))+inputs(name))
            result["storage"] = store.stats
            result["setup_s"] = time.perf_counter()-start
            print("Ready", engine, name, run, store.stats)
            monitor = Monitor(result)
            initial = counters()
            start = time.perf_counter()
            worker = None if engine == "B0" else Pool() if engine == "B1" else Engine(engine)
            m = install(store, worker, end(name))
            result["startup_s"] = time.perf_counter()-start
            result["startup_cpu_s"] = counters()["cpu_s"]-initial["cpu_s"]
            before = counters()
            start = time.perf_counter()
            monitor.m, monitor.started = m, start
            token = metrics._active.set(m)
            try:
                published = rt.materialize()
            finally:
                seconds = time.perf_counter()-start
                metrics._active.reset(token)
                result.update(seconds=seconds, resources=monitor.finish(before, seconds),
                              stages=breakdown(m, seconds), exclusive_s=m.seconds, rows=m.rows,
                              new_keys=info["new_keys"], over_target=seconds>600, progress_600=monitor.progress)
                if worker:
                    worker.close()
                result["engine_stats"] = worker.stats if worker else dict(workers=0, tasks=0, partitions=0)
                rt.state.db.close()
            assert published and m.rows["content_dedup"]
            store.verify()
            result["audit"] = audit(rt.settings)
            assert result["audit"]["valid"], result["audit"]["checks"]
            result.update(throughput=info["new_keys"]/seconds, ok=True)
        finally:
            store.close()


def main(name, engine, run):
    output = DEST/"raw"/f"{engine}-{name}-{run}.json"
    if output.exists():
        raise FileExistsError(output)
    result = dict(workload=name, engine=engine, run=int(run), ok=False, epoch=time.time())
    try:
        if os.getenv("PHASE2_RETRY"):
            limit = (CG/"memory.max").read_text().strip()
            ram = os.getenv("PHASE2_RAM","5")
            result["limit_bytes"] = None if limit == "max" else int(limit)
            result["memory_max"] = limit
            result["swap_max"] = (CG/"memory.swap.max").read_text().strip()
            assert limit == ("max" if ram == "max" else str(int(ram)*2**30))
        attempt(name, engine, run, result)
    except Exception:
        result["error"] = traceback.format_exc()
        raise
    finally:
        if result["ok"]:
            result.pop("partial", None)
        atomic_json(output, result)
        print(output, result.get("seconds"), result["ok"])


if __name__ == "__main__":
    main(*sys.argv[1:])
