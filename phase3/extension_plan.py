"""Immutable extension workload. Smoke, pilot and diagnostic runs aren't official."""
from pathlib import Path
from hashlib import sha256
import json

ROOT = Path(__file__).resolve().parent
DURATION = 120
RATES = dict(Normal=1, High=5, Extreme=10)
DRAIN_LIMIT = 1800
INIT_LIMIT = 900
AUDIT_LIMIT = 900
ENGINES = tuple(f"S{i}" for i in range(5))
OUTPUT = ROOT/"results"/"extension"
MANIFEST = ROOT/"reports"/"extension_manifest.json"


def digest(v):
    return sha256(json.dumps(v, separators=(",",":"), sort_keys=True).encode()).hexdigest()


def plans():
    for n in (5000,20000):
        yield dict(benchmark_id="B4", scenario=f"history-{n}", source="stream",
                   snapshot=str(n), history_n=n, count=20, rate=None, seconds=None)
    for name,rate in RATES.items():
        yield dict(benchmark_id="B7", scenario=name, source="load", snapshot="5000",
                   history_n=5000, count=rate*DURATION, rate=rate, seconds=DURATION)


def schedule():
    for plan in plans():
        for repeat in (1,2):
            for engine in ENGINES:
                yield plan,engine,repeat


def replay(plan):
    n,rate = plan["count"], plan["rate"]
    return dict(plan, indices=list(range(n)), delays=[0.]+[1/rate if rate else 0.]*(n-1),
                history_n=plan["snapshot"])
