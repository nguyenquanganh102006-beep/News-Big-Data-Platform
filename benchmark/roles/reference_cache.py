"""Certified expected-output cache, used ONLY outside primary measurement.

A cache is published after all four independent business gates pass. Every hit
still compares every candidate Silver value and both complete Gold projections.
Inputs, business core, models/reviews, validator code, runtime and schema are
part of the identity. Corrupt caches fail closed instead of silently rebuilding.
"""
import hashlib
from importlib.metadata import version
import json
import os
from pathlib import Path
import platform
import shutil
import sys
import time
from uuid import uuid4

from a2.config import atomic_json
from experiment import ROOT,core_fingerprint,digest

PAYLOADS=('catalog.parquet','canonical.duckdb','provisional.duckdb','origin_validation.json',
          'origin_reference.json','origin_serving.json','origin_ui.json','origin_gold.json')


def identity_hash(identity):
    return hashlib.sha256(json.dumps(identity,sort_keys=True,separators=(',',':')).encode()).hexdigest()


def verify_cache(directory,identity):
    directory=Path(directory).resolve()
    metadata=json.loads((directory/'manifest.json').read_text())
    if metadata.get('identity')!=identity or metadata.get('identity_sha256')!=identity_hash(identity):
        raise ValueError('Expected-reference cache identity differs')
    if set(metadata.get('files',{}))!=set(PAYLOADS):raise ValueError('Incomplete reference cache')
    for name,checksum in metadata['files'].items():
        path=directory/name
        if path.is_symlink() or path.resolve().parent!=directory or digest(path)!=checksum:
            raise ValueError('Expected-reference cache payload changed: '+name)
    origin=json.loads((directory/'origin_validation.json').read_text())
    if origin.get('passed') is not True or len(origin.get('checks',[]))!=4 or {row['name'] for row in origin.get('checks',[])}!={'reference','serving','ui','gold'}:
        raise ValueError('Cache was not certified by all four gates')
    for check in origin['checks']:
        report=directory/('origin_'+check['name']+'.json')
        if digest(report)!=check['sha256'] or json.loads(report.read_text()).get('passed') is not True:
            raise ValueError('Sealed cache origin gate changed')
    return metadata


class CertifiedReference:
    def __init__(self,trial):
        import polars as pl
        self.trial=Path(trial).resolve();self.experiment=self.trial.parents[1]
        self.result=json.loads((self.trial/'result.json').read_text())
        self.identity=None;self.metadata=None;self.directory=None
        result=self.result
        # W3 requires re-running normalization on every rejected record. Its
        # full-history report requires known_invalid_rows_checked from this run.
        self.full_history = result.get('workload')=='W3-238106-s20261201-frozen-v1'
        if self.full_history:
            return
        if not (result.get('manual_review_overrides') and result.get('dataset_sha256') and result.get('auxiliary_manifest_sha256')):
            return  # Legacy diagnostics use the original fresh-reference route.
        from auxiliary import activate_frozen
        activate_frozen(self.experiment)
        assert core_fingerprint()==result['core_sha256']
        dataset=self.experiment/'datasets'/result['workload']
        assert digest(dataset/'raw.parquet')==result['dataset_sha256']
        assert digest(self.experiment/'auxiliary_manifest.json')==result['auxiliary_manifest_sha256']
        invalid=dataset/'input_validation.json'
        schema=pl.read_parquet_schema(self.trial/'silver/catalog.parquet')
        names=('reference.py','gold_reference.py','processor_check.py','event_equivalence.py','reference_cache.py')
        self.identity={'version':1,'core_sha256':result['core_sha256'],'raw_sha256':result['dataset_sha256'],
            'workload':result['workload'],'auxiliary_sha256':result['auxiliary_manifest_sha256'],
            'invalid_input_manifest_sha256':digest(invalid) if invalid.exists() else None,
            'manual_review_overrides':True,'actual_catalog_schema':[(name,str(dtype)) for name,dtype in schema.items()],
            'validator_source_sha256':{name:digest(Path(__file__).with_name(name)) for name in names},
            'runtime':{'python':sys.version,'platform':platform.platform(),
                'packages':{name:version(name) for name in ('polars','duckdb','scikit-learn','numpy','scipy','fastembed','onnxruntime','geonamescache','pydantic')},
                'threads':{name:os.environ.get(name) for name in ('POLARS_MAX_THREADS','OMP_NUM_THREADS')}}}
        # JSON roundtrip normalizes tuples before equality with stored metadata.
        self.identity=json.loads(json.dumps(self.identity))
        self.directory=self.experiment/'expected_references'/identity_hash(self.identity)
        assert self.directory.resolve().is_relative_to(self.experiment)
        if self.directory.exists():
            if self.directory.is_symlink():raise ValueError('Reference cache cannot be a symlink')
            self.metadata=verify_cache(self.directory,self.identity)
            origin=(self.experiment/self.metadata['origin_trial']).resolve()
            assert origin.parent==self.experiment/'runs'
            proof=json.loads((self.directory/'origin_validation.json').read_text())
            assert proof['trial_id']==origin.name

    @property
    def hit(self):return self.metadata is not None

    def assert_sources(self):
        if self.identity is not None:
            for name,checksum in self.identity['validator_source_sha256'].items():
                assert digest(Path(__file__).with_name(name))==checksum,'Reference validator source changed during the check'

    def reference(self):
        import polars as pl
        from config import EXTRACT_SCHEMA
        from processor_check import compare
        started=time.perf_counter()
        self.assert_sources()
        expected=pl.read_parquet(self.directory/'catalog.parquet')
        actual=pl.read_parquet(self.trial/'silver/catalog.parquet')
        columns=['article_key','accident_label','filter_reason','filter_evidence','is_duplicate','duplicate_of_article_key',*EXTRACT_SCHEMA]
        comparison=compare(expected.select(columns),actual.select(columns))
        work=Path('/work')/self.experiment.name/'direct_references'/self.trial.name
        work.mkdir(parents=True,exist_ok=True)
        host=self.trial/'direct_reference';host.mkdir(exist_ok=True)
        for target in (work/'catalog.parquet',host/'catalog.parquet'):
            if target.exists() and digest(target)!=self.metadata['files']['catalog.parquet']:
                shutil.copy2(target,target.with_name('previous_expected_'+uuid4().hex+'.parquet'))
            shutil.copy2(self.directory/'catalog.parquet',target)
            assert digest(target)==self.metadata['files']['catalog.parquet']
        report={'passed':comparison['passed'],'transport_bypassed':True,'rows':expected.height,'fields':columns,
            'differences':comparison['differences'],'different_rows':comparison['different_rows'],
            'duration_seconds':time.perf_counter()-started,'normalization_reexecuted':False,
            'known_invalid_rows_from_certified_reference':self.metadata['reference_report'].get('known_invalid_rows_checked'),
            'reference_cache':{'hit':True,'manifest_sha256':digest(self.directory/'manifest.json'),'identity_sha256':identity_hash(self.identity)},
            'scope':'All candidate values compared against a prior transport-bypass control certified by all four business gates. No fresh NLP/normalization run; not human NLP ground truth.'}
        atomic_json(self.trial/'direct_reference_validation.json',report)
        self.assert_sources()
        assert report['passed'],'Candidate Silver differs from certified reference'

    def gold(self):
        import polars as pl
        from gold_reference import align_optional_cache_columns
        from processor_check import compare
        from event_equivalence import compare_gold
        self.assert_sources()
        catalog=pl.read_parquet(self.directory/'catalog.parquet')
        actual=pl.read_parquet(self.trial/'silver/catalog.parquet')
        catalog,extras=align_optional_cache_columns(catalog,actual)
        assert extras==self.metadata['gold_alignment'],'Cached Gold schema variant differs'
        full=compare(catalog,actual)
        work=Path('/work')/self.experiment.name/'gold_checks'/uuid4().hex;work.mkdir(parents=True)
        atomic_json(work/'full_silver_validation.json',full)
        assert full['passed'],'Full Silver differs from certified control'
        for name in ('canonical.duckdb','provisional.duckdb'):
            shutil.copy2(self.directory/name,work/name)
            assert digest(work/name)==self.metadata['files'][name]
        report={'batch':compare_gold(work/'canonical.duckdb',self.trial/'canonical.duckdb','canonical_'),
            'stream':compare_gold(work/'provisional.duckdb',self.trial/'provisional.duckdb','provisional_'),
            'full_silver_gate':full['passed'],'work':str(work),
            'optional_null_cache_columns_added_to_reference':extras['added'],
            'optional_null_cache_columns_removed_from_reference':extras['removed'],
            'reference_cache':{'hit':True,'manifest_sha256':digest(self.directory/'manifest.json'),'identity_sha256':identity_hash(self.identity)},
            'scope':'Every Gold fact/member/assignment/review compared to a certified independent control; expected build reused, no intermediate revision/crash claim'}
        report['passed']=all(report[mode]['passed'] for mode in ('batch','stream'))
        atomic_json(self.trial/'gold_reference_validation.json',report)
        self.assert_sources()
        assert report['passed'],'Gold differs from certified reference'

    def publish(self,validation):
        self.assert_sources()
        if self.full_history:
            return {'enabled':False,'reason':'Fresh W3 normalization and Gold verification per trial'}
        if self.identity is None:return {'enabled':False,'reason':'Legacy result lacks exact identity'}
        if self.hit:return {'hit':True,'identity_sha256':identity_hash(self.identity)}
        assert validation['passed'] and {row['name'] for row in validation['checks']}=={'reference','serving','ui','gold'}
        gold=json.loads((self.trial/'gold_reference_validation.json').read_text())
        assert gold['passed'] and not gold.get('reference_cache'), 'Seed only from freshly rebuilt independent Gold'
        work=Path(gold['work']).resolve()
        assert work.parent==Path('/work')/self.experiment.name/'gold_checks'
        parent=self.directory.parent;parent.mkdir(exist_ok=True)
        staging=parent/(self.directory.name+'.pending-'+uuid4().hex);staging.mkdir()
        shutil.copy2(self.trial/'direct_reference/catalog.parquet',staging/'catalog.parquet')
        for name in ('canonical.duckdb','provisional.duckdb'):shutil.copy2(work/name,staging/name)
        for check in validation['checks']:
            path=(self.trial/check['report']).resolve()
            assert path.parent==self.trial and digest(path)==check['sha256']
            assert json.loads(path.read_text())['passed']
            shutil.copy2(path,staging/('origin_'+check['name']+'.json'))
        atomic_json(staging/'origin_validation.json',validation)
        metadata={'identity':self.identity,'identity_sha256':identity_hash(self.identity),
            'origin_trial':str(self.trial.relative_to(self.experiment)),
            'gold_alignment':{'added':gold['optional_null_cache_columns_added_to_reference'],
                              'removed':gold['optional_null_cache_columns_removed_from_reference']},
            'reference_report':json.loads((self.trial/'direct_reference_validation.json').read_text()),
            'files':{name:digest(staging/name) for name in PAYLOADS}}
        atomic_json(staging/'manifest.json',metadata)
        verify_cache(staging,self.identity)
        self.assert_sources()
        staging.rename(self.directory)
        return {'created':True,'identity_sha256':identity_hash(self.identity),'directory':str(self.directory)}
