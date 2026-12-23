"""Build a separate SDK worker and exercise an isolated P3 fact store."""
import json
from pathlib import Path
import shutil
import subprocess
import sys
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "src"), str(Path(__file__).parent)]
from a2.config import atomic_json
from artifact_io import native_path
from checked_trial import load_checked
from experiment import current, digest, core_fingerprint, freeze_harness
from sql_query_lifecycle import BASE, EXPECTED_BASE, image_id, details

PROFILES = {
    "dynamo": ("amazon/dynamodb-local:2.5.2", 1536, "dynamodb-local", "dynamo_probe.py",
               "P3 typed KV facts and transactional fixture, single local emulator, no cloud or N5 claim"),
    "cassandra": ("cassandra:4.1.7", 2560, "cassandra", "wide_probe.py",
                  "P3 query projections, conditional publication, one node RF1, no HA or N5 claim"),
    "hbase": ("news-role-worker:roles-hbase-v1", 2560, "hbase", "wide_probe.py",
              "P3 standalone HBase with local files and embedded ZooKeeper. No HDFS durability or HA claim."),
}


def run(exp, origin, engine="dynamo"):
    server_image, memory, candidate, probe, scope = PROFILES[engine]
    image = f"news-role-worker:roles-{engine}-v1"
    compose = ["docker", "compose", "-f", "benchmark/roles/compose.yaml", "-f",
               f"benchmark/roles/compose_{engine}.yaml", "--profile", engine]
    files = ("dynamo_lifecycle.py", probe, f"serving_{engine}.py", "serving_couchdb.py",
             "serving_snapshot.py", "compose.yaml", f"compose_{engine}.yaml",
             "serving_fixture_cases.py" if engine == "dynamo" else "wide_facts.py")
    assert Path(origin).name == origin and origin.startswith("P1-")
    assert shutil.disk_usage(exp).free >= 10 * 1024**3 and image_id(BASE) == EXPECTED_BASE
    running = subprocess.check_output(["docker", "ps", "--filter", "label=com.docker.compose.project=news-role-benchmark",
                                       "--format", "{{.Names}}"], text=True)
    assert "worker" not in running and engine not in running
    source = core_fingerprint()
    assert source == json.loads((exp / "checkpoints.json").read_bytes())["core_sha256"]
    trial = exp / "runs" / origin
    primary = load_checked(trial, source)
    proof = exp / "serving_fixtures" / origin / "fixture_validation.json"
    fixture = json.loads(proof.read_bytes())
    assert fixture["status"] == "passed" and fixture["dataset_sha256"] == primary["dataset_sha256"]
    assert fixture["primary_archive_sha256"] == json.loads((trial / "artifact_archive.json").read_bytes())["sha256"]
    pointer = ROOT / "data_artifacts/dashboard_current.json"
    before = digest(pointer)
    suffix = uuid4().hex
    target = exp / (engine + "_checks") / (f"P3-{engine}-" + suffix)
    target.mkdir(parents=True)
    frozen = freeze_harness(target)
    dockerfile = ROOT / ("benchmark/roles/Dockerfile." + engine)
    shutil.copyfile(dockerfile, target / "harness_source" / dockerfile.name)
    frozen[dockerfile.name] = digest(dockerfile)
    if engine == "hbase":
        files += ("hbase-site.xml",)
        shutil.copyfile(dockerfile.parent / files[-1], target / "harness_source" / files[-1])
        frozen[files[-1]] = digest(dockerfile.parent / files[-1])
    report = dict(status="running", core_sha256=source, candidate=candidate, trial_id=target.name,
                  origin_trial=origin, dataset_sha256=primary["dataset_sha256"], fixture_sha256=digest(proof),
                  harness_sha256=frozen, base_image=EXPECTED_BASE, phases=[],
                  scope=scope)
    result = native_path(target / (engine + "_validation.json"))
    atomic_json(result, report)
    server_name = f"news-role-benchmark-{engine}-" + suffix[:12]
    owner = None
    with (target / "lifecycle.log").open("x", encoding="utf8") as log:
        def execute(cmd, expected=0):
            code = subprocess.run(cmd, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT).returncode
            if code != expected:
                raise RuntimeError(f"Unexpected exit {code} for {cmd[-1]}, expected {expected}")

        def worker(phase, code=0):
            assert image_id(image) == report["image_id"]
            assert all(digest(dockerfile.parent / name) == frozen[name] for name in (*files, dockerfile.name))
            command = compose + ["run", "-T", "--rm", "--no-deps", "--name",
                f"news-role-benchmark-worker-{engine}-" + suffix[:12] + "-" + phase, engine+"-worker",
                "python", "benchmark/roles/"+probe, "/project/data_artifacts/architecture_benchmark/" + exp.name,
                *([] if engine == "dynamo" else [engine]), target.name, origin, phase]
            execute(command, code)
            evidence = target / {"crash": "interrupted.json", "verify": "verified.json", "reopen": "reopened.json"}[phase]
            if phase != "crash":
                assert json.loads(evidence.read_bytes())["status"] == "passed"
            report["phases"].append(dict(phase=phase, exit_code=code, command=command, evidence_sha256=digest(evidence)))
            atomic_json(result, report)

        try:
            execute(["docker", "build", "--build-arg", "BASE_IMAGE=" + BASE, "-t", image,
                     "-f", "benchmark/roles/"+dockerfile.name, "benchmark/roles"])
            report["image_id"] = image_id(image)
            execute(compose + ["run", "-d", "--no-deps", "--use-aliases", "--name", server_name, "serving-"+engine])
            service = details(server_name)
            labels = service["Config"]["Labels"]
            assert labels["com.docker.compose.project"] == "news-role-benchmark"
            assert labels["com.docker.compose.service"] == "serving-"+engine
            owner = service["Id"]
            assert service["Config"]["Image"] == server_image and not service["HostConfig"].get("PortBindings")
            assert service["HostConfig"]["NanoCpus"] == 10**9 and service["HostConfig"]["Memory"] == memory*1024**2
            report.update(server=server_image, server_image=service["Image"], server_id=owner)
            worker("crash", 73)
            worker("verify")
            execute(["docker", "restart", "--timeout", "20", owner])
            assert details(owner)["State"]["StartedAt"] != service["State"]["StartedAt"]
            worker("reopen")
            report["checks"] = json.loads((target / "verified.json").read_bytes())
            report["status"] = "passed"
        except BaseException as exc:
            report.update(status="failed", error=repr(exc))
            raise
        finally:
            if owner:
                subprocess.run(["docker", "logs", "--tail", "100", owner], stdout=log, stderr=subprocess.STDOUT)
                stop = subprocess.run(["docker", "stop", "--timeout", "20", owner], stdout=log, stderr=subprocess.STDOUT)
                report["cleanup_exit_code"] = stop.returncode
                if stop.returncode:
                    report["status"] = "invalid"
            report.update(business_source_unchanged=core_fingerprint() == source,
                          production_pointer_unchanged=digest(pointer) == before,
                          fixture_unchanged=digest(proof) == report["fixture_sha256"],
                          baseline_image_unchanged=image_id(BASE) == EXPECTED_BASE)
            if not all(v for k, v in report.items() if k.endswith("_unchanged")):
                report["status"] = "invalid"
            atomic_json(result, report)
    assert report["status"] == "passed"
    print(result, flush=True)


if __name__ == "__main__":
    run(current(sys.argv[1]).resolve(), *sys.argv[2:])
