"""Summarize only checked trials belonging to the new interleaved W1 plan.

Does not pool earlier baseline series, pressure tests or concurrent readers.
Missing repetitions/gates stay explicit; this is not a P1 deployment decision.
"""
import argparse
from collections import Counter, defaultdict
from datetime import datetime,timezone
import json
import hashlib
import math
from pathlib import Path
import re
import statistics
import sys

sys.path[:0]=[str(Path(__file__).resolve().parents[2]/'src'),str(Path(__file__).parent)]
from a2.config import atomic_json
from checked_trial import load_checked
from experiment import current,digest
from baseline_summary import median_interval
from role_screen import unpaired_gain
from processor_identity import identity,stable
from visibility_metrics import summarize
from live_screen import screen


def percentile(values,fraction):
    if not values or not all(math.isfinite(value) and value>=0 for value in values):
        raise ValueError('Latency samples must be finite and nonnegative')
    return sorted(values)[int((len(values)-1)*fraction)]


def check_publications(visibility, publications, reported_count):
    """W1 uses unique article keys without retractions or repeated updates."""
    if not publications or len(publications) != reported_count:
        raise ValueError('Incomplete publication timeline')
    first_seen = Counter(row['ready'] for row in visibility)
    visible = 0
    previous = min(row['sent'] for row in visibility)
    gaps = []
    for row in publications:
        at = row['at']
        if not math.isfinite(at) or at < previous:
            raise ValueError('Publication timestamp out of order')
        gaps.append(at - previous)
        previous = at
        visible += first_seen.pop(at, 0)
        if row['rows'] != visible:
            raise ValueError('Published row count differs from visibility evidence')
    if first_seen or visible != len(visibility):
        raise ValueError('Visibility timestamp lacks a matching publication')
    return {'publication_count': len(publications), 'largest_publication_gap_s': max(gaps)}


def run(args):
    experiment=current(args.experiment).resolve()
    source=json.loads((experiment/'checkpoints.json').read_text())['core_sha256']
    assert re.fullmatch(r'[A-Za-z0-9_-]+',args.queue)
    path=experiment/(args.queue+'.json')
    # The live controller can advance while reports are being checked.
    queue_bytes=path.read_bytes()
    state=json.loads(queue_bytes)
    plan=experiment/(args.queue+'_plan.json')
    assert digest(plan)==state['plan_sha256'] and state['source_sha256']==source
    planned={job['name']:job for job in json.loads(plan.read_text())['jobs']}
    protocol=experiment/'comparison_protocol_v1.json'
    protocol_sha=digest(protocol);rules=json.loads(protocol.read_text())
    cohorts=defaultdict(lambda:defaultdict(list));excluded=[]
    for step,job in state['steps'].items():
        if not step.endswith('_check') or job['status']!='passed':continue
        parent=state['steps'][step[:-6]]
        assert parent['status']=='passed'
        for record in (job,parent):
            evidence=Path(record['evidence']['path']).resolve()
            assert evidence.is_relative_to(experiment/'runs') and digest(evidence)==record['evidence']['sha256']
        trial=Path(parent['evidence']['path']).parent
        description=json.loads((trial/'result.json').read_text())
        if description.get('profile')!='business-full-live' or description.get('purpose')!='main-comparison':continue
        try:
            result=load_checked(trial,source)
            assert result['profile']=='business-full-live' and result['purpose']=='main-comparison'
            assert result['publication_read_clients']==0 and result['rate']==5
            assert result['comparison_protocol_sha256']==protocol_sha
            assert trial.name==result['trial_id']
            assert Path(job['evidence']['path']).resolve()==trial.resolve()/'worker_validation.json'
            assert result['input_rows']==result['kafka_committed']==1000
            expected=planned[step[:-6]]['output']['expected']
            assert all(result.get(key)==value for key,value in expected.items())
            visibility_bytes=(trial/'message_visibility.json').read_bytes()
            visibility=json.loads(visibility_bytes)
            metrics=summarize(visibility,expected_rows=1000)
            publications_bytes=(trial/'publications.json').read_bytes()
            metrics.update(check_publications(visibility,json.loads(publications_bytes),result['publication_count']))
            assert metrics['latency_p50_s']==result['live_latency_p50_s']
            latencies=[row['latency'] for row in visibility]
            assert percentile(latencies,.95)==result['live_latency_p95_s']
            runtime={key:value for key,value in result['runtime'].items() if key!='container_hostname'}
            common={key:result['harness_sha256'][key] for key in
                    ('live_trial.py','bulk_trial.py','baseline.py','artifact_io.py','auxiliary.py')}
            driver=result.get('driver_file','live_trial.py')
            assert driver in ('live_trial.py','processor_live_trial.py')
            common[driver]=result['harness_sha256'][driver]
            signature=json.dumps({'dataset':result['dataset_sha256'],'cache':result['cache_profile'],
                'runtime':runtime,'common_harness':common,'driver_file':driver,
                'driver_registry_sha256':result['processor_source_sha256'].get('sdk_registry.py') if driver=='processor_live_trial.py' else None,
                'models':result['auxiliary_manifest_sha256']},sort_keys=True)
            resources=json.loads((trial/'resources.json').read_text())
            peaks=[row['cgroup_memory_peak'] for row in resources if isinstance(row.get('cgroup_memory_peak'),int)]
            cohorts[signature][result['processor']].append({'trial':result['trial_id'],'repetition':result['repetition'],
                'finished_at':result['finished_at'],
                'result_sha256':parent['evidence']['sha256'],
                'post_validation_sha256':job['evidence']['sha256'],
                'visibility_sha256':hashlib.sha256(visibility_bytes).hexdigest(),
                'publications_sha256':hashlib.sha256(publications_bytes).hexdigest(),
                'kafka_committed':result['kafka_committed'],
                'output_counts':result['correctness']['counts'],
                'processor_startup_seconds':result.get('processor_startup_seconds'),
                'model_warmup_seconds':result.get('model_warmup_seconds'),
                'visibility':metrics,
                'messages_over_target':sum(value>rules['latency_gate']['target_seconds'] for value in latencies),
                'p95_seconds':result['live_latency_p95_s'],'p99_seconds':percentile(latencies,.99),
                'end_to_end_seconds':result['end_to_end_including_engine_setup_s'],
                'cpu_seconds':result['container_cpu_seconds_including_setup'],
                'cgroup_lifetime_peak_bytes':max(peaks) if peaks else None,
                'freshness_gate_met':result['live_latency_p95_s']<=rules['latency_gate']['target_seconds'],
                'processor_identity':identity(result),
                'engine_jar':result.get('engine_jar_sha256')})
        except (AssertionError,ValueError,KeyError,OSError) as error:
            excluded.append({'trial':trial.name,'reason':repr(error)})
    groups=[]
    for signature,candidates in cohorts.items():
        group={'cohort':json.loads(signature),'candidates':{}}
        for candidate,trials in candidates.items():
            assert len({row['repetition'] for row in trials})==len(trials)
            values=[row['p95_seconds'] for row in trials]
            stable_sources=stable(trials)
            group['candidates'][candidate]={'trials':trials,'valid_repetitions':len(trials),
                'at_least_five_checked':len(trials)>=5,'adapter_sources_stable':stable_sources,
                'comparable_repetition_series':len(trials)>=5 and stable_sources,
                'median_per_trial_p95_seconds':statistics.median(values) if stable_sources else None,
                'median_per_trial_p95_bootstrap_95_interval':median_interval(values) if stable_sources else None,
                'all_freshness_gates_met':all(row['freshness_gate_met'] for row in trials)}
        base=candidates.get('polars',[])
        group['descriptive_comparisons']=[]
        if len(base)>=5 and stable(base):
            for candidate,trials in candidates.items():
                if candidate=='polars' or len(trials)<5 or not stable(trials):continue
                group['descriptive_comparisons'].append({'candidate':candidate,
                    'p95_gain':unpaired_gain([row['p95_seconds'] for row in base],[row['p95_seconds'] for row in trials])})
        group['w1_screen']=screen(candidates,rules['selection'])
        groups.append(group)
    target=experiment/'summaries'/datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')/'live_comparison_summary.json'
    target.parent.mkdir(parents=True,exist_ok=False)
    output={'queue_phase':state['phase'],'queue_sha256':hashlib.sha256(queue_bytes).hexdigest(),'plan_sha256':digest(plan),
        'target_seconds':rules['latency_gate']['target_seconds'],
        'comparison_protocol_sha256':protocol_sha,'groups':groups,'excluded_trials':excluded,
        'selection_status':'no_role_winner_selected',
        'scope':'W1 historical release to first classified private publication; excludes crawl/browser latency. Cold/warm remain separate; N5 does not replace remaining P1 candidates, pressure, recovery, full-history and integration gates.',
        'memory_scope':'cgroup lifetime high-water mark at resource sampling times, including pre-timer setup; broker samples are separate. Not an isolated primary-interval peak.'}
    atomic_json(target,output)
    print(json.dumps({'report':str(target),'cohorts':len(groups),'excluded':excluded}),flush=True)
    return target


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--experiment',required=True)
    parser.add_argument('--queue',default='p1_live_comparison')
    run(parser.parse_args())
