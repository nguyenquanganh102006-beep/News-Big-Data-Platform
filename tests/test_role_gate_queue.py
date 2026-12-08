import json
from pathlib import Path
import tempfile
import unittest

from benchmark.roles.gate_queue import newly_written,output_ok
from benchmark.roles.experiment import digest


class GateQueueTests(unittest.TestCase):
    def test_old_green_report_is_not_a_new_completed_attempt(self):
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'proof.json'
            path.write_text(json.dumps({'passed':True,'revision':1}))
            attempt={'before':[str(path)],'before_sha256':{str(path):digest(path)}}
            self.assertFalse(newly_written(path,attempt))
            path.write_text(json.dumps({'passed':True,'revision':2}))
            self.assertTrue(newly_written(path,attempt))

    def test_unknown_prior_hash_is_not_assumed_new(self):
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'proof.json';path.write_text('{}')
            self.assertFalse(newly_written(path,{'before':[str(path)]}))
            self.assertTrue(newly_written(path,{'before':[]}))

    def test_wrong_source_or_guard_failure_cannot_pass_by_status_alone(self):
        spec={'expected':{'processor':'flink'}}
        valid={'status':'passed','processor':'flink','core_sha256':'source'}
        self.assertTrue(output_ok(valid,spec,'source'))
        for changed in ({'core_sha256':'other'},{'processor':'spark'},
                        {'business_source_unchanged':False},{'production_pointer_unchanged':False},
                        {'status':'failed'}):
            with self.subTest(changed=changed):
                self.assertFalse(output_ok(dict(valid,**changed),spec,'source'))


if __name__=='__main__':
    unittest.main()
