"""Freeze the comparison protocol after baseline calibration, before candidates."""
import json,sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).parent))
from experiment import current,digest
from a2.config import atomic_json


def freeze(directory=None):
    directory=current(directory)
    prior=directory.parent/'roles_20261201_v1/runs/P0-A2-live-154327-2aa114/result.json'
    evidence=json.loads(prior.read_text(encoding='utf-8'))
    assert evidence['status']=='passed' and evidence['production_pointer_unchanged']
    output=directory/'comparison_protocol_v1.json'
    if output.exists():raise ValueError('Comparison protocol already frozen; use a new version rather than overwrite')
    protocol=dict(version='comparison-v1',resources=dict(worker_cpus=2,worker_memory_mb=5120,broker_cpus=1,broker_memory_mb=768,parallel_trials=1),
        selection=dict(priority=['correctness_and_durability','fresh_news_latency','history_rebuild','operational_complexity'],
                       min_primary_improvement_fraction=.15,max_secondary_regression_fraction=.10,min_repetitions=5,max_repetitions_if_noisy=10),
        latency_gate=dict(workload='W1 replay, 5 raw records/second',metric='p95 first committed classified serving view',
                          target_seconds=60,scope='Experiment acceptance threshold, not an Internet/RSS/browser or multi-host production SLA.',
                          calibration_source=str(prior),calibration_sha256=digest(prior),observed_smoke_p95_seconds=evidence['live_latency_p95_s']),
        cache_profiles=['cold first model initialization within measured processing','warm encoder with embeddings for measured inputs NOT precomputed'],
        notes=['No ranking is permitted on the diagnostic smoke.',
               'Native A2 serving reader fix changes the business source bundle hash but does not change NLP processing_version.',
               'Report initial visibility separately from final reconciliation and browser refresh latency.'])
    atomic_json(output,protocol)
    print(json.dumps(dict(protocol=str(output),sha256=digest(output))),flush=True)

if __name__=='__main__':freeze(sys.argv[1] if len(sys.argv)>1 else None)
