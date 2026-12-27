"""Audit RAM retries without changing official Phase 2 pairs."""
import csv
import json
from pathlib import Path

ROOT = Path("docs/benchmark/phase_2/v2")


def summarize():
    failures = {p.name for p in (ROOT/"raw").glob("B*.json") if json.loads(p.read_bytes()).get("oom")}
    assert len(failures) == 7
    table, rows = [], []
    for name in sorted(failures):
        cells = [name[:-5]]
        for part in ("retry", "retry6", "unlimited"):
            path = ROOT/part/"raw"/name
            if not path.exists():
                cells.append("—")
                continue
            r = json.loads(path.read_bytes())
            ref = json.loads((ROOT/"raw"/f"B0-{r['workload']}-1.json").read_bytes())
            assert r["snapshot"] == ref["snapshot"]
            if part == "unlimited":
                assert r["memory_max"] == r["swap_max"] == "max"
            if r["ok"]:
                assert r["audit"] == ref["audit"] and r["rows"] == ref["rows"]
                assert r["engine_stats"]["workers"] == 4
                ram = r["resources"]["peak_bytes"]/2**30
                value = f'{r["seconds"]:.2f} s · {ram:.2f} GiB'.replace(".", ",")
            else:
                assert r.get("oom") and r["exit_code"] == 137
                ram, value = None, "OOM"
            rows.append([name, part, "ok" if r["ok"] else "oom", r.get("seconds"), ram,
                         r.get("throughput"), r.get("audit", {}).get("sha256")])
            cells.append(f"[{value}]({part}/raw/{name})")
        table.append("| " + " | ".join(cells) + " |")
    with (ROOT/"retries.csv").open("w", newline="", encoding="utf8") as out:
        writer = csv.writer(out, lineterminator="\n")
        writer.writerow(["trial", "group", "status", "batch_s", "peak_gib", "new_keys_per_s", "sha256"])
        writer.writerows(rows)
    return table


if __name__ == "__main__":
    print("\n".join(summarize()))
