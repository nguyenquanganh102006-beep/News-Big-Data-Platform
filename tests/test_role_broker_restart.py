import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'benchmark/roles'))
from broker_restart import check_boundary
from simple_service_lifecycle import restart_broker, digest


class RestartTests(unittest.TestCase):
    def test_boundary_distinguishes_ready_pending_and_committed(self):
        broker = Mock()
        broker.topic = 'test'
        broker.committed.return_value = 1
        broker.end_offsets.return_value = {('test', 0): 1000}
        broker.client.hlen.return_value = 1000
        for size in (1, 512):
            broker.client.llen.side_effect = [size, 999-size]
            self.assertEqual(check_boundary(broker, size, 1000)['pending'], size)
            broker.client.llen.side_effect = [size-1, 1000-size]
            with self.assertRaises(ValueError):
                check_boundary(broker, size, 1000)

    def simulate(self, service='broker-redis', exit_code=137, restart='new'):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            proof = folder / 'broker_validation.json'
            proof.write_text('{}')
            profiles = {str(size): dict(boundary={'pending': size}, committed=1000, replayed=size)
                        for size in (1, 512)}
            stage = folder / 'restart_stage.json'
            stage.write_text(json.dumps(dict(status='awaiting_restart', proof_sha256=digest(proof),
                                             profiles=profiles)))
            (folder / 'restart_validation.json').write_text(json.dumps(dict(
                status='passed', stage_sha256=digest(stage), proof_sha256=digest(proof), profiles=profiles)))
            def details(start, running=True):
                return dict(Id='private-id', Image='pinned-image', HostConfig={},
                            Config=dict(Image='redis:7.4.2', Labels={
                                'com.docker.compose.project':'news-role-benchmark',
                                'com.docker.compose.service':service}),
                            State=dict(Running=running, OOMKilled=False, StartedAt=start,
                                       ExitCode=0 if running else exit_code))
            inspections = [json.dumps([item]) for item in (
                details('old'), details('old', False), details(restart))]
            with patch('simple_service_lifecycle.subprocess.check_output', side_effect=inspections), \
                 patch('simple_service_lifecycle.subprocess.run') as run:
                self.run_mock = run
                return restart_broker(['docker','compose'], details('old'), proof, folder, io.StringIO())

    def test_never_kill_serving_redis(self):
        with self.assertRaises(AssertionError):
            self.simulate(service='serving-redis')
        self.assertFalse(any('kill' in call.args[0] for call in self.run_mock.call_args_list))

    def test_incorrect_exit_or_unchanged_start_rejected(self):
        with self.assertRaises(AssertionError):
            self.simulate(exit_code=0)
        with self.assertRaises(AssertionError):
            self.simulate(restart='old')

    def test_kill_exact_container_and_verify_in_fresh_worker(self):
        self.assertEqual(self.simulate()['status'], 'passed')
        commands = [call.args[0] for call in self.run_mock.call_args_list]
        self.assertEqual(commands[1], ['docker','kill','--signal','KILL','private-id'])
        self.assertIn('--no-recreate', commands[2])
        self.assertIn('--stage-sha', commands[3])
        self.assertNotEqual(commands[0][commands[0].index('--name')+1],
                            commands[3][commands[3].index('--name')+1])
