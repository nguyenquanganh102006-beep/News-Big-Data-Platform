"""Engine-independent replay schedules. All delays are seconds before a send."""
from itertools import pairwise
import json
from pathlib import Path
import random

FAULTS = ("F1-before", "F1-after", "F2-before", "F2-after", "F3", "F4", "F5", "F6")
PROFILE = Path(__file__).resolve().parent / "reports/dataset_profile.json"


def scenarios(mode, seed):
    if mode not in ("quick", "pilot", "full", "sparse"):
        raise ValueError(mode)
    quick = mode == "quick"
    rng = random.Random(seed)
    plans = []

    def add(family, label, indices, history_n=400, rate=None, offsets=None):
        indices = list(indices)
        if offsets is not None:
            delays = [0.0] + [r-l for l,r in pairwise(offsets)]
        elif rate is None:
            delays = [0.0]*len(indices)
        else:
            delays = [0.0] + [1.0/rate]*(len(indices)-1)
        if len(delays) != len(indices) or any(dt < 0 for dt in delays):
            raise ValueError("invalid replay schedule")
        plans.append(dict(benchmark_id=family, scenario=label, history_n=history_n,
                          indices=indices, delays=delays, rate=rate))

    if mode == "pilot":
        # Pilot publications predate the entire history sample.
        add("pilot", "pilot", [f"p{i}" for i in range(20)], history_n=0)
        return plans
    if mode == "sparse":
        add("B1", "fixed-300-day", range(100), rate=300/86400)
        return plans

    trace = json.loads(PROFILE.read_bytes())["phase3"]
    order, offsets = trace["capture_order"], trace["captured_offset_s"]
    if len(offsets) != 100 or sorted(order) != list(range(100)):
        raise ValueError("unexpected trace")
    validate = list(range(4 if quick else 100))
    # Delay the earliest article and replay two already delivered keys.
    validate.append(validate.pop(0))
    validate.extend(["c"+str(i) for i in range(1 if quick else 10)])
    validate.extend([1, 2])
    add("B0", "correctness", validate)
    span = 4 if quick else 51
    add("B1", "trace", order[:span], offsets=offsets[:span])
    if not quick:
        # Preserve every interval, including the long backfill gap.
        add("B1", "accelerated-100000x", order, offsets=[t/100000 for t in offsets])
    for n in ((4,) if quick else (10,50,100)):
        add("B2", f"burst-{n}", range(n))
    for rate in ((10.,) if quick else (300000/86400, 10., 3000000/86400)):
        add("B3", f"rate-{rate:.4f}", range(4 if quick else 100), rate=rate)
    for n in ((50,) if quick else (50,400,800)):
        add("B4", f"history-{n}", range(4 if quick else 20), history_n=n)
    for name in FAULTS:
        indices = list(range(4 if quick else 20))
        if name == "F3":
            indices += rng.sample(indices, 2 if quick else 4)
        elif name == "F4":
            # Last publication first, earliest last. No timestamps rewritten.
            middle = indices[1:-1]
            rng.shuffle(middle)
            indices = [indices[-1], *middle, indices[0]]
        add("B5", name, indices, rate=5.)
    add("B6", "idle", [])
    return plans
