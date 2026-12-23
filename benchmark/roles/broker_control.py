"""P4 host-only start and verification for a single private benchmark cohort."""
import json
from pathlib import Path
import subprocess
import sys
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "src"), str(Path(__file__).parent)]
from a2.config import atomic_json
from checked_trial import load_checked
from experiment import core_fingerprint, current, digest
from sql_query_lifecycle import details, image_id, BASE, EXPECTED_BASE

COMPOSE = ["docker", "compose", "-f", "benchmark/roles/compose.yaml", "-f",
           "benchmark/roles/compose_redis_broker.yaml", "--profile", "redis-broker", "--profile", "workers"]
PROJECT = "news-role-benchmark"
FILES = ("broker_runtime_trial.py", "redis_watermark.py", "redis_list_broker.py",
         "broker_watermark_probe.py", "compose.yaml", "compose_redis_broker.yaml")


def service(name):
    server = details(f"{PROJECT}-{name}-1")
    labels = server["Config"]["Labels"]
    assert labels["com.docker.compose.project"] == PROJECT and labels["com.docker.compose.service"] == name
    assert server["State"]["Health"]["Status"] == "healthy"
    return server


def check(exp, jobs, source, hashes):
    output = []
    for mode in ("bulk", "live"):
        controls = []
        for backend in ("kafka", "redis512", "redis1"):
            name = f"{mode}_{backend}"
            for key in (name, name + "_check"):
                entry = jobs[key]
                assert entry["status"] == "passed"
                assert digest(Path(entry["evidence"]["path"])) == entry["evidence"]["sha256"]
            home = Path(jobs[name]["evidence"]["path"]).parent
            assert home.parent == exp / "runs" and home == Path(jobs[name+"_check"]["evidence"]["path"]).parent
            r = load_checked(home, source)
            assert r["profile"] == "P4-" + mode and r["candidate"] == backend
            assert all(r["harness_sha256"][file] == checksum for file, checksum in hashes.items())
            assert r["input_rows"] == r["broker_committed"] == 500
            if mode == "bulk":
                assert r["replay_unchanged"]
                if backend != "kafka":
                    assert r["commits"] == 2 and r["max_unacked"] == 500 and r["redis_rebuild_s"] > 0
            else:
                rows = json.loads((home / "message_visibility.json").read_bytes())
                assert len(rows) == 500 and all(row["ready"] >= row["sent"] for row in rows)
            controls.append((r["dataset_sha256"], r["wire_sha256"], r["correctness"]["counts"]))
            output.append(dict(mode=mode, backend=backend, trial_id=r["trial_id"], seconds=r["duration_s"],
                               counts=r["correctness"]["counts"], wire_sha256=r["wire_sha256"]))
        assert controls[0] == controls[1] == controls[2]
    return output


def run(exp, queue, action):
    assert queue in ("p4_runtime_w0_v1", "p4_runtime_w0_v2") and action in ("start", "finish")
    state = json.loads((exp / (queue + ".json")).read_bytes())
    source = core_fingerprint()
    assert state["source_sha256"] == source and image_id(BASE) == EXPECTED_BASE
    hashes = {file: digest(Path(__file__).parent / file) for file in FILES}
    kafka = service("kafka")
    assert kafka["Config"]["Image"] == "apache/kafka:3.9.1"
    folder = exp / "broker_control" / uuid4().hex
    folder.mkdir(parents=True)
    if action == "start":
        running = subprocess.check_output(COMPOSE + ["ps", "--status", "running", "-q", "broker-redis"], text=True)
        assert not running.strip(), "Existing Redis owner must be checked first"
        subprocess.run(COMPOSE + ["up", "-d", "--wait", "--wait-timeout", "180", "broker-redis"], check=True)
    server = service("broker-redis")
    assert server["Config"]["Image"] == "redis:7.4.2" and not server["HostConfig"].get("PortBindings")
    result = dict(status="passed", action=action, core_sha256=source, hashes=hashes,
                  redis_id=server["Id"], kafka_id=kafka["Id"])
    if action == "finish":
        proof = state["steps"]["start"]["evidence"]
        assert digest(Path(proof["path"])) == proof["sha256"]
        previous = json.loads(Path(proof["path"]).read_bytes())
        for key in ("redis_id", "kafka_id", "hashes"):
            assert previous[key] == result[key]
        try:
            result["profiles"] = check(exp, state["steps"], source, hashes)
        finally:
            subprocess.run(["docker", "stop", "--time", "20", server["Id"]], check=True)
    atomic_json(folder / (action + ".json"), result)


if __name__ == "__main__":
    run(current(sys.argv[1]).resolve(), sys.argv[2], sys.argv[3])
