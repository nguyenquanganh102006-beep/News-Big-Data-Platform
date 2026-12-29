"""Process and Linux cgroup v2 counters. Keep unavailable metrics null."""
from threading import Event,Thread
from statistics import fmean,pstdev
from pathlib import Path
import math
import time
import psutil


def percentile(xs,p):
    a=sorted(xs)
    return a[max(0,math.ceil(len(a)*p)-1)] if a else None


def summary(samples,elapsed,minimum=1000):
    valid=[r["ms"] for r in samples if r.get("ok")]
    median=percentile(valid,.5)
    p95=percentile(valid,.95)
    return dict(requests=len(samples),successful=len(valid),seconds=elapsed,
                errors=sum(not r.get("ok") for r in samples),
                timeouts=sum(r.get("error")=="TimeoutError" for r in samples),
                error_rate=sum(not r.get("ok") and r.get("error")!="TimeoutError" for r in samples)/len(samples) if samples else None,
                timeout_rate=sum(r.get("error")=="TimeoutError" for r in samples)/len(samples) if samples else None,
                mean_ms=fmean(valid) if valid else None,max_ms=max(valid,default=None),
                p50_ms=median,p95_ms=p95,p99_ms=percentile(valid,.99) if len(valid)>=minimum else None,
                tail_ratio=p95/median if median else None,qps=len(samples)/elapsed if elapsed else None,
                success_qps=len(valid)/elapsed if elapsed else None)


def cgroup():
    root=Path("/sys/fs/cgroup")
    if not (root/"cpu.stat").is_file():
        return {}
    result={}
    for filename in ("cpu.stat","memory.events"):
        for line in (root/filename).read_text().splitlines():
            key,value=line.split()
            result[key]=int(value)
    for line in (root/"io.stat").read_text().splitlines():
        for pair in line.split()[1:]:
            k,v=pair.split("=")
            result[k]=result.get(k,0)+int(v)
    return result


class Monitor:
    def __init__(self):
        self.done=Event()
        self.process=psutil.Process()
        self.cpu=[]
        self.memory=[]
        self.result={}

    def point(self):
        p=self.process
        t=p.cpu_times()
        return time.monotonic(),t.user+t.system,p.memory_info().rss/2**20

    def collect(self):
        while not self.done.wait(.2):
            self.tick()

    def tick(self):
        t,c,m=self.point()
        self.cpu.append((c-self.last[1])/max(1e-9,t-self.last[0]))
        self.memory.append(m)
        self.last=t,c,m

    def __enter__(self):
        self.start=self.last=self.point()
        self.before=cgroup()
        self.worker=Thread(target=self.collect,daemon=True)
        self.worker.start()
        return self

    def __exit__(self,*args):
        self.done.set()
        self.worker.join()
        self.tick()
        dt=self.last[0]-self.start[0]
        cpu=self.last[1]-self.start[1]
        after=cgroup()
        self.result=dict(cpu_seconds=cpu,average_cores=cpu/max(dt,1e-9),peak_cores=max(self.cpu),
                         avg_ram_mib=fmean(self.memory),peak_ram_mib=max(self.memory),
                         client_cgroup={k:after[k]-self.before.get(k,0) if k in after else None
                            for k in ("rbytes","wbytes","nr_throttled","throttled_usec","oom","oom_kill")})


def variation(values):
    return pstdev(values)/fmean(values) if len(values)>1 and fmean(values) else None


def stack_summary(points, required=None):
    """Only synchronized observations with every expected service count for the stack."""
    names=set(required or (name for p in points for name in p["services"]))
    complete=[p for p in points if names and set(p["services"])==names
              and all(r.get("rss") is not None and r.get("cpu_s") is not None
                      for r in p["services"].values())]
    services={}
    for name in sorted(names):
        seq=[(p["t"],p["services"][name]) for p in complete]
        def delta(k):
            if len(seq)<2:
                return None
            a,b=seq[0][1].get(k),seq[-1][1].get(k)
            return b-a if a is not None and b is not None and b>=a else None
        rates=[(b["cpu_s"]-a["cpu_s"])/(t2-t1) for (t1,a),(t2,b) in zip(seq,seq[1:]) if t2>t1]
        rss=[r["rss"] for t,r in seq]
        services[name]=dict(samples=len(seq),cpu_seconds=delta("cpu_s"),
            average_cores=(delta("cpu_s")/(seq[-1][0]-seq[0][0])
                           if delta("cpu_s") is not None and seq[-1][0]>seq[0][0] else None),
            peak_cores=max(rates,default=None),
            avg_mem_bytes=fmean(rss) if rss else None,peak_mem_bytes=max(rss,default=None),
            read=delta("read"),write=delta("write"),throttled_ns=delta("throttled"),
            rx_bytes=delta("rx"),tx_bytes=delta("tx"),
            peak_swap_bytes=max((r["swap"] for _,r in seq if r.get("swap") is not None),default=None),
            oom_killed=any(r["oom_killed"] for _,r in seq if "oom_killed" in r)
                       if any("oom_killed" in r for _,r in seq) else None)
    totals=[sum(r["rss"] for r in p["services"].values()) for p in complete]
    def total(k):
        values=[v[k] for v in services.values()]
        return sum(values) if values and None not in values else None
    return dict(services=services,complete_samples=len(complete),missing_samples=len(points)-len(complete),
                stack_peak_bytes=max(totals,default=None),stack_avg_bytes=fmean(totals) if totals else None,
                cpu_seconds=total("cpu_seconds"),average_cores=total("average_cores"),
                read_bytes=total("read"),write_bytes=total("write"),throttled_ns=total("throttled_ns"),
                rx_bytes=total("rx_bytes"),tx_bytes=total("tx_bytes"),
                span_s=(complete[-1]["t"]-complete[0]["t"]) if len(complete)>1 else None)


def boundary(record, edge):
    """Keep the client alive at both edges, including sub-second cells."""
    import json
    import os
    from .resume import session,atomic
    if os.environ.get("PHASE6_BUDGET")!="1" or "session" not in record:
        return
    folder=session(record["session"])/record["run_key"]
    signal=folder/(record["run_id"]+"."+edge)
    reply=signal.with_suffix("."+edge+".ack")
    atomic(signal,{"run_id":record["run_id"]})
    deadline=time.monotonic()+45
    while not reply.exists():
        if time.monotonic()>deadline:
            raise TimeoutError("No host measurement for "+edge)
        time.sleep(.01)
    data=json.loads(reply.read_bytes())
    if data["run_id"]!=record["run_id"]:
        raise RuntimeError("Mismatched host measurement")
    if edge=="stop":
        record["stack"]=data["measured"]
        record["background_stack"]=data["background"]
        record["preparation_stack"]=data["preparation"]
        record["metering_window"]="workload-only"
        record["startup_s"]=data["startup_s"]
        tmp=Path(os.environ.get("PHASE6_TMP","data_artifacts/phase6/tmp"))
        record["client_workspace_end_bytes"]=sum(p.stat().st_size for p in tmp.rglob("*") if p.is_file())
