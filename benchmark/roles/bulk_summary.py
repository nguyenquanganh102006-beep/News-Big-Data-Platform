"""Summarize checked backfill cohorts without electing an architecture winner."""
import argparse
from collections import defaultdict
from datetime import datetime,timezone
import json
import math
from pathlib import Path
import statistics
import sys

sys.path[:0]=[str(Path(__file__).resolve().parents[2]/'src'),str(Path(__file__).parent)]
from a2.config import atomic_json
from baseline_summary import median_interval
from experiment import current,digest


def summarize_values(values):
    assert values and all(math.isfinite(value) and value>=0 for value in values)
    ordered=sorted(values)
    return {'samples':len(values),'values':values,'median':statistics.median(values),
            'min':ordered[0],'max':ordered[-1],
            'median_bootstrap_95_interval':median_interval(values)}


def run(experiment):
    experiment=current(experiment).resolve()
    expected=json.loads((experiment/'checkpoints.json').read_text())['core_sha256']
    protocol=digest(experiment/'comparison_protocol_v1.json')
    cohorts=defaultdict(lambda:defaultdict(list));diagnostics=[];excluded=[]
    for path in sorted((experiment/'runs').glob('*/result.json')):
        result=json.loads(path.read_text(encoding='utf-8'))
        if result.get('profile')!='actual-Runtime-closed-watermark':continue
        brief={key:result.get(key) for key in ('trial_id','candidate','workload','cache_profile','status','repetition',
                    'input_rows','enqueue_seconds','drain_and_publish_seconds','end_to_end_including_engine_setup_s')}
        if result.get('repetition',0)==0:
            diagnostics.append(brief);continue
        reason=None
        if result['status']!='passed':reason='Trial failed'
        elif result['core_sha256']!=expected or result.get('comparison_protocol_sha256')!=protocol:reason='Different source/protocol'
        elif not result.get('auxiliary_manifest_sha256'):reason='Missing model/review manifest provenance'
        elif not result.get('replay_unchanged') or not result.get('production_pointer_unchanged') or not result.get('business_source_unchanged'):reason='Replay/preservation guard missing'
        validation=path.parent/'worker_validation.json'
        proof=json.loads(validation.read_text()) if validation.exists() else {}
        if not reason and not proof.get('passed'):reason='Worker post-validation incomplete'
        checks=proof.get('checks',[])
        if not reason and {row['name'] for row in checks}!={'reference','serving','ui','gold'}:reason='Missing post-validation gates'
        if not reason:
            for row in checks:
                gate=(path.parent/row['report']).resolve()
                if gate.parent!=path.parent.resolve() or not gate.exists() or digest(gate)!=row['sha256'] or not json.loads(gate.read_text())['passed']:
                    reason='Stale/missing/failed post-validation report';break
        if reason:
            excluded.append(dict(trial_id=result['trial_id'],reason=reason));continue
        manifest=json.loads((experiment/'datasets'/result['workload']/'manifest.json').read_text())
        assert result['dataset_sha256']==manifest['raw_sha256']
        common_harness={name:result['harness_sha256'].get(name) for name in ('bulk_trial.py','baseline.py','artifact_io.py','auxiliary.py')}
        driver=result.get('driver_file','bulk_trial.py')
        assert driver in ('bulk_trial.py','processor_backfill_trial.py'),'Unknown backfill driver; define its comparison scope first'
        recorded=result.get('processor_source_sha256',{})
        signature=json.dumps({'workload':result['workload'],'dataset_sha256':result['dataset_sha256'],
                              'cache_profile':result['cache_profile'],'core_sha256':expected,'protocol_sha256':protocol,
                              'auxiliary_manifest_sha256':result['auxiliary_manifest_sha256'],
                              'runtime':{key:value for key,value in result['runtime'].items() if key!='container_hostname'},
                              'common_harness':common_harness,'driver_file':driver,
                              'driver_sha256':result['harness_sha256'][driver],
                              'driver_registry_sha256':recorded.get('sdk_registry.py') if driver=='processor_backfill_trial.py' else None},sort_keys=True)
        resources=json.loads((path.parent/'resources.json').read_text())
        peaks=[row['cgroup_memory_peak'] for row in resources if isinstance(row.get('cgroup_memory_peak'),int)]
        used={'polars':set(),'spark':{'partition.py','spark.py','spark_exec.py'},
              'structured':{'partition.py','spark.py','spark_exec.py','structured.py'},
              'flink':{'partition.py','flink.py','row_server.py','spark_exec.py'},
              'hadoop':{'partition.py','flink.py','hadoop.py','row_server.py','spark_exec.py'},
              'storm':{'partition.py','flink.py','storm.py','row_server.py','spark_exec.py','sdk_registry.py'},
              'kafkastreams':{'partition.py','flink.py','kafkastreams.py','row_server.py','spark_exec.py','sdk_registry.py'}}
        processor_source={name:recorded[name] for name in used.get(result['candidate'],set(recorded))}
        if result['candidate']=='flink' and 'row_file_server.py' in recorded:
            processor_source['row_file_server.py']=recorded['row_file_server.py']
        if result.get('engine_jar_sha256'):processor_source['engine_jar']=result['engine_jar_sha256']
        cohorts[signature][result['candidate']].append(dict(trial_id=result['trial_id'],repetition=result['repetition'],
                     wall=result['end_to_end_including_engine_setup_s'],cpu=result.get('container_cpu_seconds_including_setup'),
                     memory=max(peaks) if peaks else None,processor_source=processor_source))
    groups=[]
    for signature,candidates in cohorts.items():
        group={'cohort':json.loads(signature),'candidates':{}}
        for candidate,rows in candidates.items():
            assert len({row['repetition'] for row in rows})==len(rows),'Repeated repetition IDs in one cohort'
            versions={json.dumps(row['processor_source'],sort_keys=True) for row in rows}
            group['candidates'][candidate]={'trials':[row['trial_id'] for row in rows],
                'repetitions':len(rows),'at_least_five_checked':len(rows)>=5,
                'adapter_sources_stable':len(versions)==1,
                'metrics':{key:summarize_values([row[key] for row in rows if row[key] is not None])
                           for key in ('wall','cpu','memory') if any(row[key] is not None for row in rows)}}
        groups.append(group)
    output=experiment/'summaries'/datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')/'bulk_summary.json'
    output.parent.mkdir(parents=True)
    report={'selection_status':'not_evaluated_remaining_role_gates','groups':groups,'diagnostic_trials':diagnostics,'excluded_main_trials':excluded,
            'scope':'Backfill cohort summary only. Wall includes engine setup/enqueue/drain/publication, excludes fixture loading/replay/export/validation. CPU is worker-only measured setup interval; memory is cgroup lifetime peak including replay. Broker/window traces remain separate. Fresh-news, durability, all compatible engines and integration gates remain required; no automatic winner.'}
    atomic_json(output,report)
    print(json.dumps({'cohorts':len(groups),'diagnostic_trials':len(diagnostics),'excluded_main_trials':len(excluded),'report':str(output)}),flush=True)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--experiment',required=True)
    run(parser.parse_args().experiment)
