import sys
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock,patch

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'benchmark/roles'))
from after_queue import same_owner,child_owner
import psutil


class DeferredOwner(unittest.TestCase):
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
