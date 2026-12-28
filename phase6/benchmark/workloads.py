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
        yield dict(cell=f"{stage}-{engine}-{i:02}", stage=stage, engine=engine, size=size,
                   scenario=scenario, users=users, mix=mix, requests=n, scope=scope,
                   **CONFIG["rounds"][stage])


def sequence(cell):
    if cell["mix"]=="all":
        from phase6.v2 import catalog
        return sorted(catalog(),key=lambda q:(q=="AQ8",q))
    mix=CONFIG["mixes"][cell["mix"]]
    ids=[mix[i%len(mix)] for i in range(cell["requests"])]
    random.Random(CONFIG["seed"]).shuffle(ids)
    return ids


def matrix():
    for stage in CONFIG["cells"]:
        for engine in CONFIG["engines"]:
            for row in cells(stage,engine):
                attempts=row["warmups"]+row["repetitions"]
                requests=attempts*(row["requests"]+int(row["scenario"]=="read_write"))
                assumptions=CONFIG["estimate"]
                seconds=(row["requests"]*assumptions["request_ms"]/1000+
                         assumptions["startup_s"]+assumptions["refresh_s"]*
                         (14 if row["scenario"] in ("catalog","sync","read_write") else 1))
                yield dict(**row,parallel_write_traces=int(row["scenario"]=="read_write"),total_requests=requests,estimated_s=round(seconds*attempts,2),
                           stack_ram_mib=CONFIG["budget"]["ram_mib"],
                           disk_reserve_gib=assumptions["disk_gib"])


if __name__=="__main__":
    rows=list(matrix())
    with (ROOT/"reports/matrix.csv").open("w",encoding="utf8",newline="") as f:
        writer=csv.DictWriter(f,fieldnames=list(rows[0]),lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    for stage in CONFIG["cells"]:
        group=[r for r in rows if r["stage"]==stage]
        print(stage,len(group),*[sum(r[k] for r in group)
              for k in ("warmups","repetitions","total_requests","estimated_s")])
