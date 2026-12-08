import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'benchmark/roles'))
from experiment import digest
from gate_queue import external_jar


class ExternalJAR(unittest.TestCase):
    def test_completed_queue_pins_engine_binary_and_proof(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);experiment=root/'exp';experiment.mkdir()
            tools=root/'tools';tools.mkdir()
            jar=tools/'storm.jar';jar.write_bytes(b'synthetic binary for path/hash test, no actual SDK claim')
            build=tools/'build.json'
            build.write_text(json.dumps({'status':'passed','engine':'storm','jar':str(jar),'jar_sha256':digest(jar)}))
            queue=experiment/'sdk.json'
            queue.write_text(json.dumps({'phase':'gate_queue_complete_remaining_plan_pending','source_sha256':'core',
                'steps':{'build':{'status':'passed','evidence':{'path':str(build),'sha256':digest(build)}}}}))
            reference={'queue':'sdk.json','step':'build'}
            self.assertEqual(external_jar(experiment,reference,'ROLE_STORM_JAR','core'),jar)
            with self.assertRaises(ValueError):external_jar(experiment,reference,'ROLE_FLINK_JAR','core')
            with self.assertRaises(ValueError):external_jar(experiment,reference,'ROLE_STORM_JAR','different')
            jar.write_bytes(b'changed')
            with self.assertRaises(ValueError):external_jar(experiment,reference,'ROLE_STORM_JAR','core')


if __name__=='__main__':unittest.main()
