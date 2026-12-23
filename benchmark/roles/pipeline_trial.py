"""Paired W2 sensitivity test. Keep the original synchronous Redis cohort immutable."""
import argparse
from pathlib import Path
import sys
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT/"src"), str(Path(__file__).parent)]
from broker_series import plan
from experiment import digest

CONTROL = "bulk-128-outstanding-v1"


def matched_plan(dependency, version=2, workload="bulk10"):
    if workload not in ("bulk10", "bulk50"):
        raise ValueError("Pipelining requires a W2 bulk workload")
    spec = plan(workload, dependency, version=version)
    spec["producer_control"] = CONTROL
    spec["scope"] += " W2 paired producer window of 128 sends. Redis uses a nontransactional pipeline."
    for filename in ("pipeline_trial.py","redis_pipeline_control.py"):
        spec["hashes"][filename] = digest(Path(__file__).with_name(filename))
    spec["jobs"] = [job for job in spec["jobs"] if not job["name"].startswith(workload+"_redis1_")]
    for job in spec["jobs"]:
        if job["args"][0] == "benchmark/roles/broker_runtime_trial.py":
            job["args"][0] = "benchmark/roles/pipeline_trial.py"
            job["output"]["expected"]["producer_control"] = CONTROL
    return spec


def run(args):
    import broker_runtime_trial as trial
    from redis_pipeline_control import PipelineProducer
    from a2.config import atomic_json

    def save(path, value):
        if path.name in ("config.json", "result.json"):
            value.update(producer_control=CONTROL, producer_window=128,
                         producer_mode="kafka-futures" if args.backend=="kafka" else "redis-pipeline")
        atomic_json(path, value)

    assert args.mode == "bulk" and args.series and args.backend in ("redis512", "kafka")
    with patch.object(trial, "Producer", PipelineProducer), patch.object(trial, "atomic_json", save):
        trial.run(args)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--experiment", required=True)
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--series", action="store_true")
    parser.add_argument("--mode", choices=["bulk"], required=True)
    parser.add_argument("--backend", choices=["kafka","redis512"], required=True)
    parser.add_argument("--repetition", type=int, required=True)
    parser.set_defaults(rate=None)
    run(parser.parse_args())
