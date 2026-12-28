"""One cell is a fixed scenario, not a cross-product of all settings."""
from pathlib import Path
import csv
import random
import yaml

ROOT = Path("phase6")
CONFIG = yaml.safe_load((ROOT/"config/benchmark.yaml").read_text(encoding="utf8"))


def cells(stage, engine):
    if engine not in CONFIG["engines"]:
        raise ValueError(engine)
    for i, (size,scenario,users,mix,n,scope) in enumerate(CONFIG["cells"][stage]):
        rounds = CONFIG["rounds"][stage].copy()
        if scenario in ("cold","refresh","sync"):
            rounds["warmups"] = 0
        yield dict(cell=f"{stage}-{engine}-{i:02}", stage=stage, engine=engine, size=size,
                   scenario=scenario, users=users, mix=mix, requests=n, scope=scope,
                   **rounds)


def sequence(cell):
    if cell["mix"]=="all":
        from phase6.v2 import catalog
        return sorted(catalog(),key=lambda q:(q=="AQ8",q))
    mix=CONFIG["mixes"][cell["mix"]]
    ids=[mix[i%len(mix)] for i in range(cell["requests"])]
    random.Random(CONFIG["seed"]).shuffle(ids)
    return ids


def pilot_keys(engine):
    return [row["cell"]+"-1" for row in cells("pilot",engine)]


def matrix():
    groups = dict(catalog="B0", cold="B1", warm="B2+B4", mixed="B3", scale="B4",
                  sync="B5", read_write="B6", refresh="B7")
    for stage in CONFIG["cells"]:
        for engine in CONFIG["engines"]:
            for row in cells(stage,engine):
                count = row["repetitions"]
                scenario = row["scenario"]
                applicable = not (scenario=="refresh" and engine in ("AN0","AN4"))
                yield dict(**row, group=groups[scenario], restarts=count,
                           warmup_passes=count*row["warmups"],
                           total_requests=count*(row["requests"]+int(scenario=="read_write")) if applicable else 0,
                           operation="measure" if applicable else "provision_only",
                           stack_ram_mib=CONFIG["budget"]["ram_mib"],
                           disk_reserve_gib=CONFIG["estimate"]["disk_gib"])


if __name__=="__main__":
    rows=list(matrix())
    with (ROOT/"reports/matrix_v3.csv").open("w",encoding="utf8",newline="") as f:
        writer=csv.DictWriter(f,fieldnames=list(rows[0]),lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    for stage in CONFIG["cells"]:
        group=[r for r in rows if r["stage"]==stage]
        print(stage,len(group),*[sum(r[k] for r in group)
              for k in ("warmup_passes","repetitions","total_requests","restarts")])
