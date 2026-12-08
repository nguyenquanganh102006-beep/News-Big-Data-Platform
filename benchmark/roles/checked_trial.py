"""Read full post-validation bundles, verifying all four evidence hashes."""
import json
from pathlib import Path
from experiment import digest


def load_checked(trial,source):
    trial=Path(trial).resolve()
    result=json.loads((trial/'result.json').read_text())
    if result['status']!='passed' or result['core_sha256']!=source:
        raise ValueError('Trial failed or has a different business core')
    if result.get('production_pointer_unchanged') is not True or result.get('business_source_unchanged') is not True:
        raise ValueError('Missing preservation guards')
    proof=json.loads((trial/'worker_validation.json').read_text())
    checks=proof.get('checks',[])
    if proof.get('passed') is not True or len(checks)!=4 or {row['name'] for row in checks}!={'reference','serving','ui','gold'}:
        raise ValueError('Incomplete post-validation bundle')
    for check in checks:
        path=(trial/check['report']).resolve()
        if path.parent!=trial or not path.exists() or digest(path)!=check['sha256']:
            raise ValueError('Stale or unsafe gate report')
        if json.loads(path.read_text()).get('passed') is not True:raise ValueError('A business gate did not pass')
    return result
