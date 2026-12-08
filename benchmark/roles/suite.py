"""Resume sequential baseline repetitions; validate each before accepting it."""
from datetime import datetime,timezone
import argparse,json,subprocess,sys,time
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(Path(__file__).parent)]
from experiment import current,digest,core_fingerprint
from a2.config import atomic_json


def run(args):
    directory=current(args.experiment)
    protocol_path=directory/'comparison_protocol_v1.json'
    protocol=json.loads(protocol_path.read_text(encoding='utf-8'))
    source=json.loads((directory/'checkpoints.json').read_text(encoding='utf-8'))['core_sha256']
    suite_path=directory/f'suite-W1-{args.cache_profile}.json'
    spec=dict(dataset=args.dataset,rate=args.rate,profile=args.cache_profile,repetitions=args.repetitions,
              core_sha256=source,protocol_sha256=digest(protocol_path))
    if suite_path.exists():
        suite=json.loads(suite_path.read_text(encoding='utf-8'))
        if suite['spec']!=spec:raise ValueError('Cannot resume a suite with changed settings')
    else:suite=dict(spec=spec,jobs={},phase='running')
    def save():atomic_json(suite_path,suite)
    save()
    for repetition in range(1,args.repetitions+1):
        if suite['jobs'].get(str(repetition),{}).get('accepted'):continue
        if core_fingerprint()!=source:raise ValueError('Frozen business code changed; do not mix repetitions')
        before={p.parent.name for p in (directory/'runs').glob('*/result.json')}
        log=directory/f'W1-{args.cache_profile}-rep{repetition}.log'
        if log.exists():
            log=log.with_name(log.stem+'-'+datetime.now(timezone.utc).strftime('%H%M%S')+'.log')
        command=['docker','compose','-f','benchmark/roles/compose.yaml','--profile','workers','run','--rm','--no-deps','worker',
                 'python','benchmark/roles/live_trial.py','--experiment','/project/data_artifacts/architecture_benchmark/'+directory.name,
                 '--dataset',args.dataset,'--rate',str(args.rate),'--purpose','main-baseline','--repetition',str(repetition),'--cache-profile',args.cache_profile]
        suite['jobs'][str(repetition)]=dict(state='running',log=str(log),started_at=datetime.now(timezone.utc).isoformat());save()
        print(json.dumps(dict(phase='main_baseline',repetition=repetition,cache=args.cache_profile,log=str(log))),flush=True)
        with log.open('w',encoding='utf-8') as output:
            process=subprocess.Popen(command,cwd=ROOT,stdout=output,stderr=subprocess.STDOUT)
            suite['jobs'][str(repetition)]['host_pid']=process.pid;save()
            exit_code=process.wait()
        new=[p for p in (directory/'runs').glob('*/result.json') if p.parent.name not in before]
        if len(new)!=1:raise RuntimeError(f'Expected one trial result, got {len(new)}; inspect {log}')
        path=new[0];result=json.loads(path.read_text(encoding='utf-8'))
        validation_log=path.parent/'post_validation.log'
        checks=[]
        with validation_log.open('w',encoding='utf-8') as output:
            for tool in ['reference.py','serving_probe.py','ui_probe.py']:
                completed=subprocess.run([sys.executable,str(Path(__file__).with_name(tool)),str(path.parent)],cwd=ROOT,stdout=output,stderr=subprocess.STDOUT)
                checks.append(completed.returncode==0)
        accepted=(exit_code==0 and result['status']=='passed' and all(checks) and result.get('business_source_unchanged')
                  and result.get('production_pointer_unchanged') and result.get('comparison_protocol_sha256')==spec['protocol_sha256'])
        eligibility=dict(accepted_for_baseline=bool(accepted),not_a_winner_decision=True,source_sha256=source,
                         protocol_sha256=spec['protocol_sha256'],checks=checks,container_exit_code=exit_code,
                         freshness_gate_met=result.get('live_latency_p95_s',float('inf'))<=protocol['latency_gate']['target_seconds'])
        atomic_json(path.parent/'eligibility.json',eligibility)
        suite['jobs'][str(repetition)].update(state='passed' if accepted else 'failed',accepted=bool(accepted),
            trial=path.parent.name,result=str(path),validation=str(validation_log),finished_at=datetime.now(timezone.utc).isoformat())
        save()
        if not accepted:raise RuntimeError(f'Baseline repetition failed validation: {path.parent.name}')
    suite['phase']='repetitions_complete';save()
    print(json.dumps(dict(phase=suite['phase'],suite=str(suite_path))),flush=True)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment');parser.add_argument('--dataset',default='W1-1000-s20261201-representative-v1')
    parser.add_argument('--rate',type=float,default=5);parser.add_argument('--repetitions',type=int,default=5)
    parser.add_argument('--cache-profile',choices=['cold','warm'],default='cold')
    run(parser.parse_args())
