"""Bound the Kafka recovery probe to a fresh single-node benchmark container."""
import json
from pathlib import Path
import subprocess
import sys
import time
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "src"), str(Path(__file__).parent)]
from a2.config import atomic_json
from artifact_io import native_path
from broker_series import COMPOSE, SERVERS
from experiment import current, core_fingerprint, digest, freeze_harness
from sql_query_lifecycle import details, image_id, BASE, EXPECTED_BASE

WORKER = ["docker", "compose", "-f", "benchmark/roles/compose.yaml", "--profile", "workers"]
BOUNDARIES = {"stage": (0, 1, 1), "before_journal": (75, 1, 1),
              "after_journal": (75, 1, 513), "verify": (0, 1000, 1000)}


def healthy(cid):
    deadline = time.monotonic()+180
    while time.monotonic() < deadline:
        state = details(cid)["State"]
        if not state["Running"]:
            raise RuntimeError("Kafka exited during startup")
        if state.get("Health", {}).get("Status") == "healthy":
            return state["StartedAt"]
        time.sleep(2)
    raise TimeoutError("Kafka not healthy")


def validate(phase, result, code, report):
    expected = BOUNDARIES[phase]
    if (code, result["committed"], result["messages"]) != expected:
        raise ValueError("Kafka journal boundary mismatch")
    if result["phase"] != phase or any(result[k] != report[k] for k in ("topic", "core_sha256", "dataset_sha256")):
        raise ValueError("Unexpected trial identity")
    if code == 75 and result["last_offset"] != 512:
        raise ValueError("Consumer did not reach the crash boundary")
    if phase == "verify":
        if result["signature"] != report["phases"]["stage"]["control"]["signature"]:
            raise ValueError("Control signature changed")
        if (result["replayed_after_crash"], result["independent_replay"]) != (512, 1000):
            raise ValueError("Incomplete replay")


def host(exp):
    assert image_id(BASE) == EXPECTED_BASE
    for name in ("news-role-benchmark-worker", "p4-log", "p4-list"):
        assert not subprocess.check_output(["docker", "ps", "-q", "--filter",
            "label=com.docker.compose.project=news-role-benchmark", "--filter", "name="+name]).strip()
    source = core_fingerprint()
    assert source == json.loads((exp/"checkpoints.json").read_bytes())["core_sha256"]
    raw = exp / "datasets/W1-1000-s20261201-representative-v1/raw.parquet"
    pointer = ROOT / "data_artifacts/dashboard_current.json"
    pointer_sha = digest(pointer)
    trial = "p4-fault-" + uuid4().hex
    target = exp / "kafka_checks" / trial
    target.mkdir(parents=True, exist_ok=False)
    report = dict(status="running", trial_id=trial, topic=trial, core_sha256=source,
                  dataset_sha256=digest(raw), harness_sha256=freeze_harness(target), phases={},
                  image_id=image_id(SERVERS["p4-log"]), worker_image=EXPECTED_BASE,
                  scope="Single-node Kafka journal and offset recovery. No replicated HA or dashboard timing.")
    owned = None
    try:
        name = "news-role-benchmark-p4-log-" + trial
        cid = subprocess.check_output(COMPOSE + ["-f", "benchmark/roles/compose_kafka_fault.yaml",
            "run", "-d", "--no-deps", "--use-aliases", "--name", name,
            "p4-log"], text=True).strip().splitlines()[-1]
        server = details(name)
        assert server["Id"].startswith(cid) and server["Config"]["Labels"]["com.docker.compose.service"] == "p4-log"
        owned = server["Id"]
        assert server["Image"] == report["image_id"]
        mount, = [m for m in server["Mounts"] if m["Destination"] == "/var/lib/kafka/data"]
        assert mount["Type"] == "volume" and len(mount["Name"]) == 64
        report.update(container=owned, volume=mount["Name"], first_start=healthy(owned))
        for phase in BOUNDARIES:
            if phase == "verify":
                subprocess.run(["docker", "restart", "--timeout", "20", owned], check=True)
                report["second_start"] = healthy(owned)
                assert report["second_start"] != report["first_start"]
            code = subprocess.run(WORKER + ["run", "-T", "--rm", "--no-deps", "--name",
                "news-role-benchmark-worker-"+trial+"-"+phase, "worker", "python",
                "benchmark/roles/kafka_recovery.py", "/project/data_artifacts/architecture_benchmark/"+exp.name,
                trial, phase]).returncode
            path = target / (phase+".json")
            result = json.loads(path.read_bytes())
            validate(phase, result, code, report)
            report["phases"][phase] = dict(result, exit_code=code, sha256=digest(path))
        report.update(status="passed", recovery_verified=True)
    except BaseException as error:
        report.update(status="failed", error=repr(error))
        raise
    finally:
        if owned:
            report["cleanup_exit_code"] = subprocess.run(["docker", "stop", "-t", "20", owned]).returncode
            with (target / "server.log").open("wb") as log:
                subprocess.run(["docker", "logs", owned], stdout=log, stderr=subprocess.STDOUT)
            if report["cleanup_exit_code"] == 0:
                report["cleanup_exit_code"] = subprocess.run(["docker", "rm", "-v", owned]).returncode
        report.update(production_pointer_unchanged=digest(pointer) == pointer_sha,
                      business_source_unchanged=source == core_fingerprint(),
                      fixture_unchanged=digest(raw) == report["dataset_sha256"],
                      baseline_image_unchanged=image_id(BASE) == EXPECTED_BASE)
        if report.get("cleanup_exit_code") != 0 or not all(
                v for k, v in report.items() if k.endswith("_unchanged")):
            report["status"] = "invalid"
        atomic_json(native_path(target / "kafka_fault_validation.json"), report)
    assert report["status"] == "passed"


if __name__ == "__main__":
    host(current(sys.argv[1]).resolve())
