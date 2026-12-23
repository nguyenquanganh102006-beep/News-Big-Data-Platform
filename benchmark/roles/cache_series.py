"""Run isolated P5 cache trials serially with a two-CPU, five-GiB total budget."""
from pathlib import Path
import json
import random
import shutil
import subprocess
import sys
import time
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "src"), str(Path(__file__).parent)]
from a2.config import atomic_json
from artifact_io import hydrate_evidence
from checked_trial import load_checked
from experiment import core_fingerprint, current, digest, freeze_harness
from sql_query_lifecycle import details, image_id, BASE, EXPECTED_BASE

FILES = ("compose.yaml", "compose_memcached.yaml", "compose_redis_cache.yaml")
COMPOSE = ["docker", "compose"]
for file in FILES:
    COMPOSE.extend(["-f", "benchmark/roles/" + file])
COMPOSE.extend(["--profile", "workers", "--profile", "memcached", "--profile", "redis-cache"])
SERVICES = {
    "none": ("worker", None, None),
    "redis": ("redis-cache-worker", "serving-query-redis", "redis:7.4.2"),
    "memcached": ("memcached-worker", "serving-memcached", "memcached:1.6.33-alpine"),
}
SEED = 20261219


def schedule():
    jobs = []
    for repetition in range(1, 6):
        group = [dict(backend=b, clients=c, repetition=repetition)
                 for b in SERVICES for c in (1, 5, 10)]
        random.Random(SEED + repetition).shuffle(group)
        jobs.extend(group)
    return jobs


def run(experiment, origin):
    experiment = current(experiment).resolve()
    assert Path(origin).name == origin and origin.startswith("P1-")
    source = core_fingerprint()
    assert source == json.loads((experiment / "checkpoints.json").read_bytes())["core_sha256"]
    pointer = ROOT / "data_artifacts/dashboard_current.json"
    pointer_sha = digest(pointer)
    trial = experiment / "runs" / origin
    primary = load_checked(trial, source)
    hydrate_evidence(trial)
    database = trial / "canonical.duckdb"
    mounted = "/project/data_artifacts/architecture_benchmark/" + experiment.name + "/"
    home = experiment / "cache_series" / ("P5-" + uuid4().hex[:12])
    home.mkdir(parents=True, exist_ok=False)
    evidence = home / "series.json"
    frozen = freeze_harness(home)
    jobs = schedule()
    images = {image: image_id(image) for _, _, image in SERVICES.values() if image}
    report = dict(status="running", core_sha256=source, origin_trial=origin, seed=SEED, jobs=jobs,
                  dataset_sha256=primary["dataset_sha256"], source_database_sha256=digest(database),
                  worker_image=EXPECTED_BASE, images=images, completed=[], harness_sha256=frozen,
                  scope="DuckDB normalized facts, preconnected readers, isolated immutable generation switch. "
                        "Cache cold, not OS cold. Per-query cache. Includes JSON and checksum. "
                        "Excludes browser, publication, service startup and external validation from pack time.")
    atomic_json(evidence, report)
    with (home / "series.log").open("x", encoding="utf8") as log:
        def execute(cmd):
            subprocess.run(cmd, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT, check=True)
        try:
            for i, job in enumerate(jobs):
                assert shutil.disk_usage(experiment).free >= 8 * 1024**3
                assert image_id(BASE) == EXPECTED_BASE and core_fingerprint() == source
                for file in (*FILES, "cache_latency.py", "query_cache.py", "query_pack.py",
                             "serving_snapshot.py", "cache_series.py"):
                    assert digest(Path(__file__).parent / file) == frozen[file]
                running = subprocess.check_output(["docker", "ps", "--filter",
                    "label=com.docker.compose.project=news-role-benchmark", "--format", "{{.Names}}"], text=True)
                assert not any(label in running for label in ("worker", "serving-query-redis", "serving-memcached"))
                worker, service, image = SERVICES[job["backend"]]
                directory = home / f"trial-{i:02d}"
                cmd = COMPOSE + ["run", "-T", "--rm", "--no-deps", "--name",
                    "news-role-benchmark-worker-cache-" + uuid4().hex[:10], worker, "python",
                    "benchmark/roles/cache_latency.py", mounted + database.relative_to(experiment).as_posix(),
                    mounted + directory.relative_to(experiment).as_posix(), job["backend"],
                    str(job["clients"]), str(job["repetition"])]
                report["current_job"] = dict(index=i, command=cmd)
                atomic_json(evidence, report)
                start = time.perf_counter()
                try:
                    if service:
                        execute(COMPOSE + ["up", "-d", "--wait", "--wait-timeout", "120", service])
                        server = details("news-role-benchmark-" + service + "-1")
                        labels = server["Config"]["Labels"]
                        assert labels["com.docker.compose.project"] == "news-role-benchmark"
                        assert labels["com.docker.compose.service"] == service and server["Image"] == images[image]
                        assert server["State"]["Health"]["Status"] == "healthy"
                        limits = server["HostConfig"]
                        assert limits["NanoCpus"] == 10**9 and limits["Memory"] == 1024**3
                        assert not limits.get("PortBindings")
                    ready = time.perf_counter()
                    execute(cmd)
                    end = time.perf_counter()
                finally:
                    if service:
                        execute(COMPOSE + ["stop", "--timeout", "15", service])
                path = directory / "trial.json"
                value = json.loads(path.read_bytes())
                assert all(value[k] == v for k, v in job.items())
                assert value["status"] == "passed" and value["packs"] == job["clients"] * 62
                assert value["script_sha256"] == frozen["cache_latency.py"]
                assert value["source_database_sha256"] == report["source_database_sha256"]
                assert value["samples_sha256"] == digest(directory / "samples.json")
                assert value["core_sha256"] == source and digest(pointer) == pointer_sha
                assert value["answers_sha256"] == report.setdefault("answers_sha256", value["answers_sha256"])
                report["completed"].append(dict(job, path=path.relative_to(home).as_posix(),
                    sha256=digest(path), server_setup_s=ready-start, worker_wall_s=end-ready))
                atomic_json(evidence, report)
            assert core_fingerprint() == source and digest(database) == report["source_database_sha256"]
            report.update(status="passed", production_pointer_unchanged=True, business_source_unchanged=True)
            del report["current_job"]
        except BaseException as exc:
            report.update(status="failed", error=repr(exc))
            raise
        finally:
            atomic_json(evidence, report)
    print(evidence, flush=True)


if __name__ == "__main__":
    run(sys.argv[1], sys.argv[2])
