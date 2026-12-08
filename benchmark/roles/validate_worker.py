"""Post-validation inside the pinned worker; never a measured candidate job.

Host hydration happens first. Large reference processing stays on /work rather
than consuming Windows RAM or writing thousands of files through the mount.
Windows dashboard AppTest is a separate deployment gate already exercised by
the initial baseline; this reports Linux validation explicitly.
"""
import argparse
from datetime import datetime,timezone
import json
from pathlib import Path
import sys
from types import SimpleNamespace

ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(Path(__file__).parent)]
from a2.config import atomic_json
from experiment import core_fingerprint,digest


def run(path):
    trial=Path(path).resolve()
    assert trial.is_relative_to((ROOT/'data_artifacts/architecture_benchmark').resolve())
    if (trial/'artifact_archive.json').exists():
        assert (trial/'artifact_hydrated.json').exists(),'Hydrate evidence on the host before starting validation'
    result=json.loads((trial/'result.json').read_text())
    assert result['status']=='passed' and result['core_sha256']==core_fingerprint()
    assert result['production_pointer_unchanged'] and result['business_source_unchanged']
    report={'passed':False,'environment':'docker-linux-pinned-worker','trial_id':result['trial_id'],
            'scope':'Post-run functional validation; excluded from timing and not a winner decision','checks':[]}
    output=trial/'worker_validation.json'
    try:
        from reference import run as reference
        from serving_probe import run as serving
        from ui_probe import run as ui
        from gold_reference import run as gold
        from reference_cache import CertifiedReference
        certified=CertifiedReference(trial)
        report['reference_control']='certified_expected_cache' if certified.hit else 'fresh_transport_bypass_and_Gold_rebuild'
        for name,call,filename in [
            ('reference',certified.reference if certified.hit else lambda:reference(trial,work_root='/work'),'direct_reference_validation.json'),
            ('serving',lambda:serving(trial),'geography_serving_probe.json'),
            ('ui',lambda:ui(trial),'dashboard_validation.json'),
            ('gold',certified.gold if certified.hit else lambda:gold(SimpleNamespace(trial=str(trial),work_root='/work')),'gold_reference_validation.json')]:
            call()
            check=json.loads((trial/filename).read_text())
            assert check['passed'],name
            report['checks'].append({'name':name,'report':filename,'sha256':digest(trial/filename)})
            atomic_json(output,report)
        assert core_fingerprint()==result['core_sha256']
        report['passed']=True
        report['reference_cache']=certified.publish(report)
        atomic_json(output,report)
        from release_work import release
        report['scratch_release']=release(trial)
    except BaseException as error:
        report['passed']=False
        report['business_checks_passed']={row['name'] for row in report['checks']}=={'reference','serving','ui','gold'}
        report['error']=repr(error)
        raise
    finally:
        report['finished_at']=datetime.now(timezone.utc).isoformat()
        atomic_json(output,report)
        print(json.dumps(report),flush=True)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('trial')
    run(parser.parse_args().trial)
