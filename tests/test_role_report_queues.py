import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'benchmark/roles'))
from report import planned_queue_phases


class ReportQueues(unittest.TestCase):
    def test_unstarted_waiting_and_terminal_are_distinguished(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            for name in ('new','waiting','done'):
                (root/(name+'_plan.json')).write_text(json.dumps({'id':name}))
            (root/'waiting_deferred.json').write_text(json.dumps({'phase':'waiting_for_observed_owner'}))
            (root/'done.json').write_text(json.dumps({'phase':'gate_queue_complete_remaining_plan_pending'}))
            phases=planned_queue_phases(root)
            self.assertEqual(phases['new_plan.json'],'planned_no_owner_recorded')
            self.assertEqual(phases['waiting_deferred.json'],'waiting_for_observed_owner')
            self.assertNotIn('waiting_plan.json',phases)
            self.assertEqual(phases['done.json'],'gate_queue_complete_remaining_plan_pending')

    def test_path_escape_is_rejected_and_legacy_plan_alias_uses_declared_id(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);plan=root/'new_plan.json'
            for identity in ('../outside','/outside'):
                plan.write_text(json.dumps({'id':identity}))
                with self.assertRaises(ValueError):planned_queue_phases(root)
            plan.write_text(json.dumps({'id':'legacy_gate'}))
            (root/'legacy_gate.json').write_text(json.dumps({'phase':'running'}))
            self.assertEqual(planned_queue_phases(root),{'legacy_gate.json':'running'})


if __name__=='__main__':unittest.main()
