"""Functional scratch-release test with fabricated tiny files, never NLP evidence."""
import argparse
from datetime import datetime,timezone
import json
from pathlib import Path
import shutil
import sys
import tempfile
from uuid import uuid4

ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(Path(__file__).parent)]
from a2.config import atomic_json
from artifact_io import export_evidence,hydrate_evidence,sha256
from experiment import current,core_fingerprint
from release_work import release


def run(args):
    experiment=current(args.experiment).resolve()
    home=experiment.parent
    before=core_fingerprint()
    report={'passed':False,'scope':'Scratch-release filesystem/protection test with fabricated tiny fixtures; not business/NLP correctness or performance evidence'}
    output=experiment/'maintenance_checks'/datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')/'maintenance_validation.json'
    output.parent.mkdir(parents=True)
    try:
        with tempfile.TemporaryDirectory(prefix='release_guard_',dir=home) as temporary:
            fake=Path(temporary).resolve()
            assert fake.parent==home and fake.name.startswith('release_guard_')
            work=Path('/work')/fake.name
            assert work.resolve().parent==Path('/work') and not work.exists()
            work.mkdir()
            try:
                trial_id='P1-bulk-fixture-'+uuid4().hex[:8]
                source=work/trial_id;source.mkdir()
                target=fake/'runs'/trial_id
                result={'trial_id':trial_id,'status':'passed','business_source_unchanged':True,'production_pointer_unchanged':True}
                atomic_json(source/'result.json',result)
                (source/'silver').mkdir();(source/'silver/catalog.parquet').write_bytes(b'fabricated catalog fixture, not a real parquet')
                export_evidence(source,target);hydrate_evidence(target)
                direct=work/'direct_references'/trial_id;direct.mkdir(parents=True)
                (direct/'catalog.parquet').write_bytes((source/'silver/catalog.parquet').read_bytes())
                (target/'direct_reference').mkdir();shutil.copy2(direct/'catalog.parquet',target/'direct_reference/catalog.parquet')
                gold=work/'gold_checks'/uuid4().hex;gold.mkdir(parents=True)
                atomic_json(gold/'full_silver_validation.json',{'passed':True,'fixture_only':True})
                for name in ('canonical.duckdb','provisional.duckdb'):(gold/name).write_bytes(b'fabricated tiny DB fixture')
                checks=[]
                for name in ('reference','serving','ui','gold'):
                    filename='gold_reference_validation.json' if name=='gold' else name+'_check.json'
                    proof={'passed':True,'fixture_only':True}
                    if name=='gold':proof['work']=str(gold)
                    atomic_json(target/filename,proof)
                    checks.append({'name':name,'report':filename,'sha256':sha256(target/filename)})
                atomic_json(target/'worker_validation.json',{'passed':False,'checks':checks})
                try:release(target)
                except AssertionError:pass
                else:raise AssertionError('Release accepted a failed validation')
                assert source.exists() and direct.exists() and gold.exists()
                atomic_json(target/'worker_validation.json',{'passed':True,'checks':checks})
                bundle=fake/'exports'/source.with_suffix('.evidence.zip').name
                original=bundle.read_bytes();bundle.write_bytes(original+b'corruption-fixture')
                try:release(target)
                except AssertionError:pass
                else:raise AssertionError('Release accepted a corrupt retained archive')
                assert source.exists() and direct.exists() and gold.exists()
                bundle.write_bytes(original)
                external=direct/'external-link';external.symlink_to(target,target_is_directory=True)
                try:release(target)
                except AssertionError:pass
                else:raise AssertionError('Release accepted a scratch symlink to retained evidence')
                assert source.exists() and target.exists() and gold.exists()
                external.unlink()
                outcome=release(target)
                assert outcome['complete'] and not source.exists() and not direct.exists() and not gold.exists()
                assert not source.with_suffix('.evidence.zip').exists()
                assert (fake/'exports'/source.with_suffix('.evidence.zip').name).exists()
                assert (target/'silver/catalog.parquet').exists() and (target/'direct_reference/catalog.parquet').exists()
                assert release(target)==outcome, 'Completed release is not idempotent'
                report.update(passed=True,refused_failed_validation=True,retained_archive_and_catalogs=True,
                              refused_corrupt_archive=True,refused_external_symlink=True,
                              exact_scratch_targets_removed=True,idempotent=True)
            finally:
                assert work.resolve().parent==Path('/work') and work.name.startswith('release_guard_')
                shutil.rmtree(work)
    except BaseException as error:
        report['error']=repr(error);raise
    finally:
        report['business_source_unchanged']=core_fingerprint()==before
        assert report['business_source_unchanged']
        atomic_json(output,report)
        print(json.dumps(report),flush=True)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--experiment',required=True)
    run(parser.parse_args())
