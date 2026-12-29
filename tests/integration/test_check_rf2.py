import unittest

from tests.integration.check_rf2 import audit


HEALTHY = """Status: HEALTHY
/a2/bronze/a.orc 50 bytes, replicated: replication=2, 1 block(s): OK
/a2/flink/_metadata 12 bytes, replicated: replication=2, 1 block(s): OK
Total files: 2
Total files: 0
Default replication factor: 2
Average block replication: 2.0
Under-replicated blocks: 0
Over-replicated blocks: 0
Missing blocks: 0
Corrupt blocks: 0
"""


class ReplicationTests(unittest.TestCase):
    def test_full_inventory(self):
        self.assertEqual(audit(HEALTHY)["files_checked"], 2)

    def test_reject_partial_mixed_or_degraded_inventory(self):
        for old, new in (
            ("replication=2", "replication=3"),
            ("Total files: 2", "Total files: 3"),
            ("blocks: 0", "blocks: 1"),
            ("HEALTHY", "CORRUPT"),
            ("factor: 2", "factor: 3"),
            ("2.0", "1.9"),
        ):
            with self.subTest(old=old), self.assertRaises(ValueError):
                audit(HEALTHY.replace(old, new, 1))
