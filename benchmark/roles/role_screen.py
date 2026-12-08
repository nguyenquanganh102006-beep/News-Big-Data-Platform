"""Backfill-only statistical screen; never selects or deploys a P1 winner.

Read a SHA-validated bulk summary and resample candidate series independently.
Full fresh-news/fault/integration gates remain necessary beyond this component.
"""
import argparse
from datetime import datetime,timezone
import json
import math
from pathlib import Path
import random
import statistics
import sys

sys.path[:0]=[str(Path(__file__).resolve().parents[2]/'src'),str(Path(__file__).parent)]
from a2.config import atomic_json
from experiment import current,digest


def unpaired_gain(baseline,candidate,seed=20261201,draws=5000):
    if min(len(baseline),len(candidate))<5:
        raise ValueError('At least five samples per candidate required')
    if not all(math.isfinite(value) and value>0 for values in (baseline,candidate) for value in values):
        raise ValueError('Timing samples must be positive and finite')
    def gain(base,other):
        return 1-statistics.median(other)/statistics.median(base)
    rng=random.Random(seed)
    samples=sorted(gain(rng.choices(baseline,k=len(baseline)),rng.choices(candidate,k=len(candidate))) for _ in range(draws))
    return {'baseline_samples':len(baseline),'candidate_samples':len(candidate),'gain_fraction':gain(baseline,candidate),
            'unpaired_bootstrap_95_interval':[samples[int(.025*(draws-1))],samples[int(.975*(draws-1))]],
            'seed':seed,'bootstrap_draws':draws,
            'scope':'Descriptive within-series resampling; does not correct time/batch/background-load differences or establish a causal engine advantage'}


def run(args):
    experiment=current(args.experiment).resolve()
    summary=Path(args.summary).resolve()
    assert summary.is_relative_to(experiment/'summaries')
    data=json.loads(summary.read_text())
    protocol=json.loads((experiment/'comparison_protocol_v1.json').read_text())
    # Freeze the decision thresholds from the role protocol, not observed data.
    rules=protocol['selection']
    rows=[]
    for group in data['groups']:
        base=group['candidates'].get('polars')
        if not base:continue
        def timings(entry):
            result={}
            for name in entry['trials']:
                trial=json.loads((experiment/'runs'/name/'result.json').read_text())
                assert trial['status']=='passed' and trial['repetition'] not in result
                result[trial['repetition']]=trial['end_to_end_including_engine_setup_s']
            return result
        for candidate,entry in group['candidates'].items():
            if candidate=='polars':continue
            row={'workload':group['cohort']['workload'],'candidate':candidate,'baseline':'polars',
                 'status':'insufficient_checked_repetitions','candidate_repetitions':entry['repetitions'],
                 'baseline_repetitions':base['repetitions']}
            if (entry['at_least_five_checked'] and base['at_least_five_checked'] and
                entry['adapter_sources_stable'] and base['adapter_sources_stable']):
                try:gain=unpaired_gain(list(timings(base).values()),list(timings(entry).values()))
                except ValueError as error:row.update(status='unmatched_repetitions',reason=str(error))
                else:
                    regression={key:entry['metrics'][key]['median']/base['metrics'][key]['median']-1
                                for key in ('cpu','memory') if key in base['metrics'] and key in entry['metrics']}
                    primary=(gain['gain_fraction']>=rules['min_primary_improvement_fraction'] and
                             gain['unpaired_bootstrap_95_interval'][0]>0)
                    secondary=(set(regression)=={'cpu','memory'} and
                               all(value<=rules['max_secondary_regression_fraction'] for value in regression.values()))
                    row.update(status='backfill_screen_pass' if primary and secondary else 'backfill_screen_does_not_support_replacement',
                               primary=gain,secondary_median_regression_fraction=regression,
                               primary_threshold_pass=primary,secondary_threshold_pass=secondary)
            rows.append(row)
    output={'phase':'P1_incomplete','selection_status':'no_role_winner_selected',
            'scope':'Backfill-only screening. Not fresh-news, durability, full integration or deployment approval.',
            'temporal_limit':'Candidates were measured in separate series with recorded interruptions and repairs, including an engine restart before the last Hadoop 50K trial. All valid trials retained. Finalists require a new interleaved comparison with baseline; this descriptive interval is not a causal confidence claim.',
            'bulk_summary':str(summary),'bulk_summary_sha256':digest(summary),
            'comparison_protocol_sha256':digest(experiment/'comparison_protocol_v1.json'),
            'thresholds':{key:rules[key] for key in ('min_primary_improvement_fraction','max_secondary_regression_fraction','min_repetitions')},
            'comparisons':rows,'role_gate_evidence_not_assessed_by_this_screen':['remaining processors','W1 candidate repetitions','engine fault/recovery','W4','full-history finalists','integration'],
            'generated_at':datetime.now(timezone.utc).isoformat()}
    target=summary.parent/'backfill_screen.json'
    assert not target.exists(),'Keep earlier screens immutable'
    atomic_json(target,output)
    print(json.dumps({'report':str(target),'comparisons':rows}),flush=True)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment',required=True);parser.add_argument('--summary',required=True)
    run(parser.parse_args())
