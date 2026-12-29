"""Rerun the selected 32-observation pilot once against a single changed layer."""
import argparse
import json
import os
from pathlib import Path
from hashlib import sha256

from phase7.profile_fixtures import frozen
from phase7.profile_pilot_report import sanitized
from phase7.profile_report import aggregate, records
from phase7.profile_sweep import Config, PROJECT, command, encode, trial


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--execute", action="store_true", required=True)
    parser.add_argument("--project", choices=[PROJECT], required=True)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--report", required=True, type=Path)
    parser.add_argument("--jar", required=True, type=Path)
    parser.add_argument("--baseline", type=Path, default=Path("data_artifacts/phase77/pilot01"))
    parser.add_argument("--timeout", type=int, default=300)
    parser.set_defaults(model_dir=None)
    args = parser.parse_args()
    if args.report.exists() or args.output.exists():
        raise FileExistsError("Use a fresh output directory and report")
    baseline = json.loads((args.baseline / "summary.json").read_bytes())
    context = json.loads((args.baseline / "context.json").read_bytes())
    fixture = args.baseline / "pilot.json"
    if (sha256(fixture.read_bytes()).hexdigest() != context["fixture_hash"]
            or sha256(args.jar.read_bytes()).hexdigest() != context["jar_hash"]
            or os.getenv("PHASE77_PROFILE", "0") != context["profile"]):
        raise ValueError("Unexpected fixture, jar or profiling mode")
    image = command(["docker", "image", "inspect", "--format", "{{.Id}}", os.environ["PHASE7_APPS_IMAGE"]]).strip()
    args.output.mkdir(parents=True)
    result = trial(args, Config(**baseline["selected"]), fixture, json.loads(fixture.read_bytes()))
    raw = json.loads((args.output / result["raw"]).read_bytes())
    telemetry = aggregate(records(args.project, raw["started_at"], raw["finished_at"]))
    outcome = {"result": result, "image": image, "stages": telemetry,
               "baseline_context": context, "equal": baseline["legacy"]["state"] == result["state"],
               "metrics": sanitized(raw, result, context["fixture_hash"])}
    frozen(args.report, encode(outcome) + b"\n")
    print(json.dumps({"equal": outcome["equal"], "rate": result["rate"], "p95_ms": result["p95_ms"]}))
    if not outcome["equal"]:
        raise RuntimeError("Pilot business state mismatch")


if __name__ == "__main__":
    main()
