"""Cache integrity guards only; synthetic payloads do not prove NLP equivalence."""
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'benchmark/roles'))
from experiment import digest
from reference_cache import CertifiedReference,identity_hash,verify_cache,PAYLOADS


class ReferenceCacheGuards(unittest.TestCase):
    def test_w3_always_checks_rejections_and_gold_fresh(self):
        with tempfile.TemporaryDirectory() as directory:
            trial=Path(directory)/'runs'/'example'
            trial.mkdir(parents=True)
            (trial/'result.json').write_text(json.dumps(dict(
                workload='W3-238106-s20261201-frozen-v1', manual_review_overrides=True,
                dataset_sha256='input',auxiliary_manifest_sha256='model')))
            control=CertifiedReference(trial)
            self.assertFalse(control.hit)
            self.assertIn('Fresh W3',control.publish({'passed':True})['reason'])

    def fixture(self,root):
        identity={'core':'core-a','input':'input-a','model':'model-a','schema':['field']}
        for name in PAYLOADS:(root/name).write_bytes(b'synthetic immutable expected-output fixture')
        checks=[]
        for name in ('reference','serving','ui','gold'):
            file=root/('origin_'+name+'.json');file.write_text('{"passed":true}')
            checks.append({'name':name,'sha256':digest(file)})
        (root/'origin_validation.json').write_text(json.dumps({'passed':True,
            'checks':checks}))
        manifest={'identity':identity,'identity_sha256':identity_hash(identity),
                  'files':{name:digest(root/name) for name in PAYLOADS}}
        (root/'manifest.json').write_text(json.dumps(manifest))
        return identity,manifest

    def test_changed_input_core_model_or_schema_cannot_hit(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);identity,_=self.fixture(root)
            verify_cache(root,identity)
            for key in identity:
                with self.subTest(key=key):
                    other=dict(identity);other[key]='different'
                    with self.assertRaises(ValueError):verify_cache(root,other)

    def test_tampered_payload_and_unsafe_or_incomplete_inventory_fail_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);identity,manifest=self.fixture(root)
            (root/'canonical.duckdb').write_bytes(b'changed')
            with self.assertRaises(ValueError):verify_cache(root,identity)
            identity,manifest=self.fixture(root)
            manifest['files']['../outside']='not an allowed payload'
            (root/'manifest.json').write_text(json.dumps(manifest))
            with self.assertRaises(ValueError):verify_cache(root,identity)

    def test_missing_business_gate_cannot_certify_cache(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);identity,manifest=self.fixture(root)
            (root/'origin_validation.json').write_text(json.dumps({'passed':True,'checks':[{'name':'reference'}]}))
            manifest['files']['origin_validation.json']=digest(root/'origin_validation.json')
            (root/'manifest.json').write_text(json.dumps(manifest))
            with self.assertRaises(ValueError):verify_cache(root,identity)


if __name__=='__main__':unittest.main()
