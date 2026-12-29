"""Strict complete-case scoring, after correctness and approval only."""
import math
from statistics import fmean
import yaml
from .workloads import CONFIG as WORKLOADS, ROOT

CONFIG=yaml.safe_load((ROOT/"config/scoring.yaml").read_text(encoding="utf8"))


def normalized(values,direction):
    if not values or direction not in ("higher","lower") or any(
            not isinstance(v,(float,int)) or isinstance(v,bool) or not math.isfinite(v) or v<0 for v in values):
        raise ValueError("Missing or invalid metric")
    lo,hi=min(values),max(values)
    if lo==hi:
        return [1.0]*len(values)
    return [((v-lo) if direction=="higher" else (hi-v))/(hi-lo) for v in values]


def axes_for(profiles, approved=False):
    """profiles[id] = {correct: bool, axes: {axis: {group: {metric: value}}}}."""
    if not approved or set(profiles)!=set(WORKLOADS["engines"]):
        raise ValueError("Incomplete or unapproved matrix")
    eligible=sorted(k for k,v in profiles.items() if v.get("correct") is True)
    if len(eligible)<2:
        raise ValueError("No comparable candidates")
    axes={}
    for axis,metrics in CONFIG["metrics"].items():
        groups=[profiles[k]["axes"][axis] for k in eligible]
        if not groups[0] or any(set(g)!=set(groups[0]) for g in groups):
            raise ValueError("Unequal query coverage")
        scores={}
        for name in sorted(groups[0]):
            if any(any(g[name].get(m) is None for m in metrics) for g in groups):
                raise ValueError("Missing metric")
            rows=[normalized([g[name][m] for g in groups],direction) for m,direction in metrics.items()]
            scores.setdefault(name.split("::")[0],[]).append(list(map(fmean,zip(*rows))))
        # Equal class weights within each cell, then equal weights between cells.
        cells=[list(map(fmean,zip(*members))) for members in scores.values()]
        axes[axis]=dict(zip(eligible,map(fmean,zip(*cells))))
    return axes


def sensitivity(profiles, approved=False):
    axes=axes_for(profiles,approved)
    eligible=axes["performance"]
    if any(set(w)!=set(axes) or sum(w.values())!=100 or min(w.values())<0
           for w in CONFIG["weights"].values()):
        raise ValueError("Invalid weights")
    return {label:{k:sum(axes[axis][k]*w for axis,w in weights.items()) for k in eligible}
            for label,weights in CONFIG["weights"].items()}
