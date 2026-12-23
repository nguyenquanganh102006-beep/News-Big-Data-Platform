"""Run one W3 Gold serving probe in its own bounded Docker service."""
import json
from pathlib import Path
import subprocess
import sys
from uuid import uuid4

from a2.config import atomic_json
from artifact_io import native_path
from checked_trial import load_checked
from experiment import current, core_fingerprint, digest, freeze_harness

ROOT = Path(__file__).resolve().parents[2]


def host(exp, origin, engine, candidate, scope, compose, image, validate, *, script=None, extra=()):
    service = "serving-" + engine
    from artifact_io import hydrate_evidence
    from sql_query_lifecycle import details, image_id, BASE, EXPECTED_BASE
    assert image_id(BASE) == EXPECTED_BASE
    assert not subprocess.check_output(["docker", "ps", "--filter",
        "label=com.docker.compose.project=news-role-benchmark", "--filter",
        "name=news-role-benchmark-worker", "-q"]).strip()
    source = core_fingerprint()
    assert source == json.loads((exp / "checkpoints.json").read_bytes())["core_sha256"]
    fixture = exp / "runs" / origin
    primary = load_checked(fixture, source)
    hydrate_evidence(fixture)
    database = fixture / "canonical.duckdb"
    pointer = ROOT / "data_artifacts/dashboard_current.json"
    original, pointer_sha = digest(database), digest(pointer)
    key = uuid4().hex[:12]
    trial = f"P5-{engine}-" + key
    target = exp / f"{engine}_checks" / trial
    target.mkdir(parents=True, exist_ok=False)
    report = dict(status="running", candidate=candidate, trial_id=trial, origin_trial=origin,
                  core_sha256=source, dataset_sha256=primary["dataset_sha256"], ranking_eligible=False,
                  harness_sha256=freeze_harness(target), source_database_sha256=original,
                  worker_image=EXPECTED_BASE, scope=scope)
    owned = None
    try:
        subprocess.run(compose + ["pull", service], check=True, timeout=1800)
        report["image_id"] = image_id(image)
        name = f"news-role-benchmark-{engine}-" + key
        cid = subprocess.check_output(compose + ["run", "-d", "--no-deps", "--use-aliases",
            "--name", name, service], text=True).strip().splitlines()[-1]
        container = details(name)
        assert container["Id"].startswith(cid) and container["Config"]["Labels"][
            "com.docker.compose.service"] == service
        owned = container["Id"]
        report["server_id"] = owned
        assert container["Image"] == report["image_id"]
        assert container["HostConfig"]["NanoCpus"] == 10**9
        assert container["HostConfig"]["Memory"] == 3 * 2**30
        subprocess.run(compose + ["run", "-T", "--rm", "--no-deps", "--name",
            f"news-role-benchmark-worker-{engine}-" + key, engine+"-worker", "python",
            script or f"benchmark/roles/{engine}_probe.py", "/project/data_artifacts/architecture_benchmark/" + exp.name,
            origin, trial, *extra], check=True)
        result = json.loads((target / "answers.json").read_bytes())
        assert result["database_sha256"] == original
        validate(result)
        report.update(result, status="passed", queries_equal=True, all_facts_equal=True)
    except BaseException as exc:
        report.update(status="failed", error=repr(exc))
        raise
    finally:
        if owned:
            report["cleanup_exit_code"] = subprocess.run(["docker", "stop", "-t", "20", owned]).returncode
            with (target / "server.log").open("wb") as log:
                subprocess.run(["docker", "logs", owned], stdout=log, stderr=subprocess.STDOUT)
            if report["cleanup_exit_code"] == 0:
                report["cleanup_exit_code"] = subprocess.run(["docker", "rm", "-v", owned]).returncode
        report.update(fixture_unchanged=digest(database) == original,
                      production_pointer_unchanged=digest(pointer) == pointer_sha,
                      business_source_unchanged=core_fingerprint() == source,
                      baseline_image_unchanged=image_id(BASE) == EXPECTED_BASE)
        if report.get("cleanup_exit_code") != 0 or not all(
                v for k, v in report.items() if k.endswith("_unchanged")):
            report["status"] = "invalid"
        atomic_json(native_path(target / f"{engine}_validation.json"), report)
    assert report["status"] == "passed"


def dispatch(engine, candidate, scope, compose, image, worker, validate):
    experiment = current(sys.argv[1]).resolve()
    assert (experiment / "runs" / sys.argv[2]).resolve().parent == experiment / "runs"
    if len(sys.argv) == 3:
        host(experiment, sys.argv[2], engine, candidate, scope, compose, image, validate)
    else:
        assert (experiment / f"{engine}_checks" / sys.argv[3]).resolve().parent == experiment / f"{engine}_checks"
        worker(experiment, sys.argv[2], sys.argv[3])
