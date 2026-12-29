"""The same logical trace and durability checks are shared by all backends."""
from dataclasses import dataclass,asdict
from hashlib import sha256
import json

BROKERS = ("kafka","redpanda","rabbitmq","redis")
PROFILES = {"kafka":("baseline","durable"),"redpanda":("durable",),
            "rabbitmq":("durable",),"redis":("baseline","durable")}
FAULTS = ("before_ack","after_ack","producer_crash","broker_crash","backlog_restart","reclaim")
SIZES = {"smoke":100,"pilot":1000,"S":10000,"M":50000,"L":100000}


def digest(value):
    return sha256(json.dumps(value,sort_keys=True,allow_nan=False).encode()).hexdigest()


def tuning(broker,profile,cpu):
    if profile not in PROFILES[broker]:
        raise ValueError("unsupported or duplicate profile")
    i = {2:0,4:1,6:2}[cpu]
    sizes = {"kafka":(8,128,512),"redpanda":(16,128,512),
             "rabbitmq":(8,64,256),"redis":(4,64,256)}
    return dict(broker=broker,profile=profile,broker_cpu=cpu,client_cpu=8-cpu,
                strategy=("latency","balanced","throughput")[i],
                partitions=(1,4,8)[i],batch=sizes[broker][i],linger_ms=(0,2,5)[i],
                batch_bytes=(16384,131072,524288)[i],fetch=(65536,524288,2097152)[i],
                compression=("none","lz4","zstd")[i] if broker in BROKERS[:2] else "none",
                producers=(1,2,4)[i],consumers=(1,2,4)[i])


@dataclass(frozen=True)
class Job:
    family: str
    case: str
    size: str
    count: int
    repeat: int
    readers: int = 1
    writers: int = 1

    def data(self):
        return asdict(self)


def suite(mode,c):
    if mode=="init":
        return
    if mode in ("smoke","pilot","correctness"):
        for size in (("S","M","L") if mode=="correctness" else (mode,)):
            yield Job("Q0","equivalence",size,SIZES[size],1)
        if mode!="pilot":
            return
        for case in ("trace","stress","capacity"):
            yield Job("Q3",case,"pilot",1000,1,c["consumers"],c["producers"])
        return
    if mode!="official":
        raise ValueError(mode)
    p,r = c["producers"],c["consumers"]
    def perf(family,case,size,count,readers=1,writers=1):
        for repeat in range(4):
            yield Job(family,case,size,count,repeat,readers,writers)
    yield from perf("Q1","single","S",1000)
    yield from perf("Q1","batch","S",10000)
    yield from perf("Q1","parallel","M",50000,1,4)
    yield from perf("Q2","single","S",1000)
    yield from perf("Q2","batch","S",10000)
    for rate,count in (("trace",1000),("high",100),("burst",1000),("stress",10000)):
        yield from perf("Q3",rate,"S",count,r,p)
    yield from perf("Q3","saturation","L",100000,r,p)
    yield from perf("Q4","pressure","S",1200,1,p)
    yield from perf("Q5","replay","S",10000)
    for n in (1,2,4,8):
        yield from perf("Q5","scale","M",50000,n)
    for fault in FAULTS:
        for i in (1,2):
            yield Job("Q6",fault,"S",100,i)
