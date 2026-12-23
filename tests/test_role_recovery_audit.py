from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'benchmark/roles'))
from recovery_audit import audit_case


class RecoveryAuditTests(unittest.TestCase):
    def setUp(self):
        self.owners = {k: dict(remaining_live_members=[], remaining_observed_descendants=[])
                       for k in ('crashed_owner', 'recovery_owner')}
        self.case = dict(passed=True, recovered_processor='storm', process_supervision=self.owners,
                         processor_execution=dict(before_crash_calls=1, recovery_calls=0),
                         checks={k: dict(passed=True, different_sections=[], differences={})
                                 for k in ('canonical', 'provisional')})
        self.marker = dict(point='after_publish', processor='storm', committed=0, revision=500,
                           counts=dict(articles=500, messages=500, quarantined=0), processor_calls=[{}])
        self.recovery = dict(processor='storm', processor_calls=[], revision=500, outcome=dict(
            counts=self.marker['counts'].copy(), kafka_committed=500,
            consumed=dict(received=500, inserted=0, replayed=500, unchanged=0, updated=0, quarantined=0)))

    def check(self):
        return audit_case('after_publish', self.case, 'storm', self.recovery, self.owners, self.marker, 500)

    def test_reuse_of_saved_silver_is_valid(self):
        self.assertEqual(self.check()['consumed']['replayed'], 500)

    def test_correct_total_does_not_hide_new_inserts(self):
        self.recovery['outcome']['consumed'].update(inserted=1, replayed=499)
        with self.assertRaisesRegex(ValueError, 'replay count'):
            self.check()

    def test_early_commit_invalidates_recovery(self):
        self.marker['committed'] = 1
        with self.assertRaisesRegex(ValueError, 'pre-restart'):
            self.check()

    def test_worker_surviving_crash_invalidates_recovery(self):
        self.owners['crashed_owner']['remaining_observed_descendants'].append(101)
        with self.assertRaisesRegex(ValueError, 'Live descendants'):
            self.check()

    def test_candidate_never_called(self):
        self.marker['processor_calls'] = []
        with self.assertRaisesRegex(ValueError, 'processor call'):
            self.check()

    def test_gold_changes_even_with_same_counts(self):
        self.case['checks']['canonical']['different_sections'].append('event members')
        with self.assertRaisesRegex(ValueError, 'Gold mismatch'):
            self.check()
