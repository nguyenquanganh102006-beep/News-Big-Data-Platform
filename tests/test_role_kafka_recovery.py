from collections import namedtuple
from pathlib import Path
import sys
import unittest
from unittest.mock import Mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "benchmark/roles"))
from kafka_recovery import read_batch
from kafka_fault_lifecycle import validate


class KafkaRecoveryTests(unittest.TestCase):
    def test_split_delivery_and_wrong_offset(self):
        tp = namedtuple("Partition", "topic partition")("t", 0)
        record = namedtuple("Record", "topic partition offset value")
        a, b = record("t", 0, 1, b"a"), record("t", 0, 2, b"b")
        client = Mock()
        client.poll.side_effect = [{}, {tp: [a]}, {tp: [b]}]
        self.assertEqual(read_batch(client, tp, 1, [b"a", b"b"]), [a, b])
        for invalid in (b, a._replace(value=b"x"), a._replace(partition=1)):
            client.poll.side_effect = [{tp: [invalid]}]
            with self.assertRaises(ValueError):
                read_batch(client, tp, 1, [b"a"])

    def test_boundary_requires_abrupt_exit_and_no_ack(self):
        report = dict(topic="a", core_sha256="b", dataset_sha256="c")
        row = dict(report, phase="after_journal", committed=1, messages=513, last_offset=512)
        validate("after_journal", row, 75, report)
        for change, code in [({}, 0), (dict(committed=513), 75), (dict(messages=1), 75),
                             (dict(topic="other"), 75), (dict(last_offset=10), 75)]:
            with self.assertRaises(ValueError):
                validate("after_journal", dict(row, **change), code, report)

    def test_recovery_checks_both_groups_and_control(self):
        report = dict(topic="a", core_sha256="b", dataset_sha256="c")
        row = dict(report, phase="verify", committed=1000, messages=1000, signature={"facts":"a"},
                   replayed_after_crash=512, independent_replay=1000)
        report["phases"] = {"stage": {"control": {"signature": {"facts":"a"}}}}
        validate("verify", row, 0, report)
        for change in [dict(signature={}), dict(independent_replay=999), dict(replayed_after_crash=0)]:
            with self.assertRaises(ValueError):
                validate("verify", dict(row, **change), 0, report)
