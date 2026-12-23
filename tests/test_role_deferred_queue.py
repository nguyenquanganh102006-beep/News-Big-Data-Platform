import sys
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock,patch

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'benchmark/roles'))
from after_queue import same_owner,child_owner,run,digest
from types import SimpleNamespace
import psutil


class DeferredOwner(unittest.TestCase):
    def test_rearm_preserves_failed_record_and_rejects_active_copy(self):
        with tempfile.TemporaryDirectory() as directory:
            exp=Path(directory).resolve()
            plan=exp/'next_plan.json'
            plan.write_text(json.dumps(dict(id='next',requires_queue='parent.json')))
            owner=dict(pid=1,pid_creation=100,phase='failed')
            (exp/'parent.json').write_text(json.dumps(owner))
            original=exp/'next_deferred.json'
            original.write_text(json.dumps(dict(owner,phase='deferred_failed',plan_sha256=digest(plan))))
            before=digest(original)
            args=SimpleNamespace(experiment=str(exp),plan=str(plan),owner_state=None,attempt='retry')
            with patch('after_queue.current',return_value=exp),patch('after_queue.same_owner',return_value=False):
                with self.assertRaisesRegex(AssertionError,'Dependency did not finish'):
                    run(args)
                self.assertEqual(digest(original),before)
                self.assertEqual(json.loads((exp/'retry_next_deferred.json').read_bytes())['phase'],'deferred_failed')
                args.attempt='second'
                with patch('after_queue.same_owner',side_effect=[False,True]):
                    with self.assertRaisesRegex(RuntimeError,'already watching'):
                        run(args)
                plan.write_text(plan.read_text()+' ')
                with self.assertRaisesRegex(ValueError,'unchanged'):
                    run(args)

    def test_recycled_pid_is_not_waited_on(self):
        process=Mock();process.create_time.return_value=200
        with patch('after_queue.psutil.Process',return_value=process):
            self.assertFalse(same_owner({'pid':7,'pid_creation':100}))
        process.cmdline.assert_not_called()

    def test_wrong_process_with_same_creation_is_rejected(self):
        process=Mock();process.create_time.return_value=100
        process.cmdline.return_value=['python','unrelated.py']
        with patch('after_queue.psutil.Process',return_value=process):
            with self.assertRaises(RuntimeError):same_owner({'pid':7,'pid_creation':100})

    def test_exact_queue_is_live_and_missing_pid_is_terminal(self):
        process=Mock();process.create_time.return_value=100
        process.cmdline.return_value=['python','benchmark\\roles\\gate_queue.py','--plan','example.json']
        with patch('after_queue.psutil.Process',return_value=process):
            self.assertTrue(same_owner({'pid':7,'pid_creation':100}))
        with patch('after_queue.psutil.Process',side_effect=psutil.NoSuchProcess(7)):
            self.assertFalse(same_owner({'pid':7,'pid_creation':100}))

    def test_transitive_wait_requires_explicit_supervisor_type(self):
        process=Mock();process.create_time.return_value=100
        process.cmdline.return_value=['python','benchmark/roles/after_queue.py','--plan','next.json']
        with patch('after_queue.psutil.Process',return_value=process):
            with self.assertRaises(RuntimeError):same_owner({'pid':7,'pid_creation':100})
            self.assertTrue(same_owner({'pid':7,'pid_creation':100},'after_queue.py'))

    def test_venv_launcher_is_resolved_to_actual_python_child(self):
        with tempfile.TemporaryDirectory() as directory:
            marker=Path(directory)/'queue.json'
            marker.write_text(json.dumps({'pid':20,'pid_creation':101}))
            launcher=Mock(pid=10);launcher.poll.return_value=None
            actual=Mock(pid=20);actual.create_time.return_value=101
            actual.parents.return_value=[Mock(pid=10)]
            actual.cmdline.return_value=['python','benchmark/roles/gate_queue.py']
            with patch('after_queue.psutil.Process',return_value=actual):
                self.assertEqual(child_owner(launcher,marker,100),(20,101))
                actual.parents.return_value=[Mock(pid=30)]
                with self.assertRaises(AssertionError):child_owner(launcher,marker,100)

    def test_exited_launcher_without_observed_owner_does_not_restart(self):
        with tempfile.TemporaryDirectory() as directory:
            launcher=Mock(pid=10);launcher.poll.return_value=1
            self.assertIsNone(child_owner(launcher,Path(directory)/'missing.json',100))


if __name__=='__main__':unittest.main()
