"""Describe checked 10K pressure trials without turning send rate into capacity."""
import argparse
from datetime import datetime,timezone
import hashlib
import json
from pathlib import Path
import sys
import zipfile

ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(Path(__file__).parent)]
from a2.config import atomic_json
from checked_trial import load_checked
from experiment import current,core_fingerprint,digest
from visibility_metrics import summarize


def run(args):
    experiment=current(args.experiment).resolve()
    source=json.loads((experiment/'checkpoints.json').read_text())['core_sha256']
    assert core_fingerprint()==source
    rows=[];excluded=[]
    for path in sorted((experiment/'runs').glob('*/result.json')):
        result=json.loads(path.read_text())
        if result.get('profile')!='business-full-live' or result.get('purpose')!='calibration':continue
        if result.get('workload')!='W1-10000-s20261201-frozen-v1' or result.get('rate') not in (50,200):continue
        trial=path.parent
        try:result=load_checked(trial,source)
        except (OSError,ValueError,KeyError) as error:
            excluded.append({'trial':trial.name,'reason':str(error)});continue
        proof=json.loads((trial/'worker_validation.json').read_text())
        if proof.get('scratch_release',{}).get('complete') is not True:
            excluded.append({'trial':trial.name,'reason':'Validated business reports exist; scratch/archive release is not complete yet'});continue
        metadata=json.loads((trial/'artifact_archive.json').read_text())
        archive=(experiment/metadata['archive_relative_to_experiment']).resolve()
        assert archive.parent==experiment/'exports' and archive.name==trial.name+'.evidence.zip'
        assert digest(archive)==metadata['sha256'],'Pressure archive changed'
        assert proof['scratch_release']['archive_sha256']==metadata['sha256']
        visibility=trial/'message_visibility.json';checksum=digest(visibility)
        with zipfile.ZipFile(archive) as bundle:
            entries=[item for item in bundle.infolist() if item.filename=='message_visibility.json']
            assert len(entries)==1
            with bundle.open(entries[0]) as stream:
                h=hashlib.sha256()
                for chunk in iter(lambda:stream.read(1024*1024),b''):h.update(chunk)
            assert h.hexdigest()==checksum,'Visibility file differs from primary archive'
        metrics=summarize(json.loads(visibility.read_text()),result['input_rows'])
        assert metrics['latency_p50_s']==result['live_latency_p50_s']
        assert metrics['latency_p95_s']==result['live_latency_p95_s']
        rows.append({'trial_id':trial.name,'nominal_release_rate_per_s':result['rate'],
            'workload':result['workload'],'visibility_sha256':checksum,'archive_sha256':metadata['sha256'],
            'metrics':metrics,'runtime':result.get('runtime'),
            'source_scope':'Frozen raw replay through actual Kafka/Runtime; no fresh network crawl'})
    report={'generated_at':datetime.now(timezone.utc).isoformat(),'core_sha256':source,
        'selection_status':'not_evaluated_diagnostic_pressure_only','trials':rows,'excluded':excluded,
        'both_nominal_rates_have_checked_trial':{row['nominal_release_rate_per_s'] for row in rows}=={50,200},
        'limitations':['N1 diagnostics per nominal rate, not a statistical ranking or product SLA.',
            'Visibility waiting includes processing/publish and is not broker consumer lag.',
            'First classified publication does not certify independent label accuracy or browser refresh.',
            'Report includes producer release schedule actually observed and drain after last send.']}
    target=experiment/'summaries'/datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    target.mkdir(parents=True,exist_ok=False);atomic_json(target/'pressure_summary.json',report)
    print(json.dumps({'report':str(target/'pressure_summary.json'),'checked_trials':len(rows),'excluded':len(excluded)}),flush=True)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--experiment',required=True)
    run(parser.parse_args())
