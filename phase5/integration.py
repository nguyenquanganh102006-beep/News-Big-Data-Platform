"""Pending, offline verification for the selected engine + broker pair.

    python -m phase5.integration
    python -m phase5.integration --selection selection.json --proof proof.json

After both decisions, prepare selection.json with engine (S0..S4), broker,
profile and phase5_report_sha256 (digest of the reviewed official report).
The external isolated integration job uses the 19-item Phase 3 A2 oracle
fixture, the selected engine config, and a fresh private broker namespace.
It must exit once before ACK, restart from the durable checkpoint, and
replay the input. Keep the original A2 ingress order and map every broker
position to an unambiguous journal identity. Do not start production A2.

proof.json includes those four selection keys plus isolation=OFFICIAL_ISOLATED,
engine_config, dataset_hash, audit (post restart), replay_audit (after replay),
delivery (phase5.delivery.Ledger.status()), checkpoint_restored=true,
replayed_ids (all input sequence IDs), redelivered_before_ack=true and
phase5_report (path relative to proof.json). The verifier never starts a
broker or implies that an external job has already been executed.
"""
import argparse
import csv
from hashlib import sha256
import json
from pathlib import Path

from .plans import PROFILES

P3 = Path(__file__).resolve().parents[1] / "phase3/v2/a2"


def verify(selection, proof, oracle, frozen, report_hash):
    engine, broker = selection["engine"], selection["broker"]
    if engine not in frozen or selection["profile"] not in PROFILES.get(broker, ()):
        raise ValueError("Unknown integration pair or durability profile")
    for field in ("engine", "broker", "profile", "phase5_report_sha256"):
        if proof[field] != selection[field]:
            raise ValueError(f"Wrong selection for {field}")
    if (proof["isolation"] != "OFFICIAL_ISOLATED" or proof["engine_config"] != frozen[engine]
            or proof["phase5_report_sha256"] != report_hash):
        raise ValueError("Invalid integration provenance")
    if proof["dataset_hash"] != oracle["dataset_hash"]:
        raise ValueError("Wrong A2 input sequence")
    reference = oracle["audit"]
    if (not all(reference["checks"].values()) or proof["audit"] != reference
            or proof["replay_audit"] != reference):
        raise ValueError("A2 Silver, versions or provisional Gold differ from reference")
    expected = reference["messages"]
    stats = proof["delivery"]
    if (any(stats[key] != expected for key in ("expected", "received", "acknowledged"))
            or any(stats[key] != 0 for key in ("ordering", "failed_ack", "corrupt", "missing", "pending"))
            or proof["checkpoint_restored"] is not True or proof["redelivered_before_ack"] is not True
            or stats["duplicates"] < 1 or sorted(proof["replayed_ids"]) != list(range(expected))):
        raise ValueError("Incomplete delivery, checkpoint recovery or replay")


def inspect(selection=None, proof=None):
    checks = P3 / "reports/checks.csv"
    if not checks.exists():
        return "PENDING · Phase 3 has no completed report"
    with checks.open(encoding="utf-8-sig", newline="") as stream:
        rows = list(csv.DictReader(stream))
    keys = {(r["engine"], r["benchmark"], r["scenario"], r["repeat"]) for r in rows if r["status"] == "pass"}
    if len(keys) != 265 or len(rows) != 265:
        return "PENDING · Phase 3 verification incomplete"
    if not selection or not proof:
        return "PENDING · Need selected pair and isolated integration evidence"
    evidence = json.loads(proof.read_bytes())
    report = (proof.parent / evidence["phase5_report"]).resolve()
    verify(json.loads(selection.read_bytes()), evidence,
           json.loads((P3 / "reports/oracle.json").read_bytes()),
           json.loads((P3 / "frozen.json").read_bytes()), sha256(report.read_bytes()).hexdigest())
    return "PASS · Submitted integration evidence matches the A2 reference"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--selection", type=Path)
    parser.add_argument("--proof", type=Path)
    args = parser.parse_args()
    print(inspect(args.selection, args.proof))
