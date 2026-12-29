"""Negative checks for the offline proof verifier, without executing A2."""
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from phase5 import integration


class ProofTests(unittest.TestCase):
    def test_does_not_infer_winner(self):
        with TemporaryDirectory() as tmp, patch.object(integration, "P3", Path(tmp)):
            self.assertTrue(integration.inspect().startswith("PENDING"))

    def test_reject_changed_gold_and_missing_checkpoint(self):
        selected = dict(engine="S0", broker="rabbitmq", profile="durable", phase5_report_sha256="hash")
        reference = dict(messages=2, checks={"unchecked": True}, silver="silver", gold="gold")
        oracle = dict(dataset_hash="fixture", audit=reference)
        delivery = dict(expected=2, received=2, acknowledged=2, pending=0, missing=0,
                        ordering=0, corrupt=0, failed_ack=0, duplicates=1)
        proof = dict(selected, engine_config={}, isolation="OFFICIAL_ISOLATED", audit=reference,
                     replay_audit=reference, delivery=delivery, dataset_hash="fixture",
                     checkpoint_restored=True, redelivered_before_ack=True, replayed_ids=[0, 1])
        integration.verify(selected, proof, oracle, {"S0": {}}, "hash")
        for change in (dict(replay_audit=dict(reference, gold="changed")), dict(checkpoint_restored=False),
                       dict(isolation="PRELIMINARY_NON_ISOLATED"), dict(delivery=dict(delivery, pending=1)),
                       dict(replayed_ids=[0, 0]), dict(broker="kafka")):
            with self.subTest(change=change), self.assertRaises(ValueError):
                integration.verify(selected, dict(proof, **change), oracle, {"S0": {}}, "hash")
