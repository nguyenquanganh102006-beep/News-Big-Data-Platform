"""Run full functional post-validation, preserving every validation attempt."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT/'src'), str(Path(__file__).parent)]
from a2.config import atomic_json
from experiment import core_fingerprint, digest


def validate(path):
    trial = Path(path).resolve()
    assert trial.is_relative_to((ROOT/'data_artifacts/architecture_benchmark').resolve())
    from artifact_io import hydrate_evidence
    hydrate_evidence(trial)
    result = json.loads((trial/'result.json').read_text(encoding='utf-8'))
    assert result['status'] == 'passed'
    assert result['production_pointer_unchanged'] and result['business_source_unchanged']
    assert core_fingerprint() == result['core_sha256']
    # atomic_json adds a UUID temporary suffix; leave room below Windows 260.
    attempt = trial/'checks'/datetime.now(timezone.utc).strftime('%H%M%S%f')
    attempt.mkdir(parents=True)
    tools = [('reference.py', 'direct_reference_validation.json'),
             ('serving_probe.py', 'geography_serving_probe.json'),
             ('ui_probe.py', 'dashboard_validation.json')]
    checks = []
    for name, report_name in tools:
        with (attempt/(name+'.log')).open('w', encoding='utf-8') as output:
            completed = subprocess.run([sys.executable, str(Path(__file__).with_name(name)), str(trial)],
                                       cwd=ROOT, stdout=output, stderr=subprocess.STDOUT)
        report = trial/report_name
        checks.append({'tool': name, 'exit_code': completed.returncode,
                       'report_sha256': digest(report) if report.exists() else None})
        atomic_json(attempt/'validation.json', {'passed': False, 'phase': name, 'checks': checks,
                                                'result_sha256': digest(trial/'result.json')})
        assert completed.returncode == 0, f'{name} failed: {attempt}'
    relative = trial.relative_to(ROOT).as_posix()
    command = ['docker', 'compose', '-f', 'benchmark/roles/compose.yaml', '--profile', 'workers',
               'run', '--rm', '--no-deps', 'worker', 'python', 'benchmark/roles/gold_reference.py', '/project/'+relative]
    with (attempt/'gold_reference.py.log').open('w', encoding='utf-8') as output:
        completed = subprocess.run(command, cwd=ROOT, stdout=output, stderr=subprocess.STDOUT)
    gold_report = trial/'gold_reference_validation.json'
    checks.append({'tool': 'gold_reference.py', 'exit_code': completed.returncode,
                   'report_sha256': digest(gold_report) if gold_report.exists() else None})
    passed = completed.returncode == 0 and core_fingerprint() == result['core_sha256']
    eligibility = {'passed': passed, 'trial_id': result['trial_id'], 'checks': checks,
                   'result_sha256': digest(trial/'result.json'), 'ranking_eligible': False,
                   'note': 'Functional full-business gate only; repetitions, performance, resource and recovery gates remain separate.'}
    atomic_json(attempt/'validation.json', eligibility)
    print(json.dumps(eligibility), flush=True)
    assert passed, f'Full functional gate failed: {attempt}'


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('trials', nargs='+')
    for path in parser.parse_args().trials:
        validate(path)
