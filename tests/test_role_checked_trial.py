import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'benchmark/roles'))
from checked_trial import load_checked
from experiment import digest


class CheckedTrial(unittest.TestCase):
    def test_rejects_tampered_gate_and_repeated_check_names(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            (root/'result.json').write_text(json.dumps({'status':'passed','core_sha256':'core',
                'production_pointer_unchanged':True,'business_source_unchanged':True}))
            checks=[]
            for name in ('reference','serving','ui','gold'):
                file=root/(name+'.json');file.write_text('{"passed":true}')
                checks.append({'name':name,'report':file.name,'sha256':digest(file)})
            proof=root/'worker_validation.json'
            proof.write_text(json.dumps({'passed':True,'checks':checks}))
            self.assertEqual(load_checked(root,'core')['status'],'passed')
            (root/'gold.json').write_text('{"passed":false}')
            with self.assertRaises(ValueError):load_checked(root,'core')
            (root/'gold.json').write_text('{"passed":true}')
            proof.write_text(json.dumps({'passed':True,'checks':checks+[checks[0]]}))
            with self.assertRaises(ValueError):load_checked(root,'core')


if __name__=='__main__':unittest.main()
