"""Static gate for the native publication reader, using already checked Gold.

No live writer or performance claim: the concurrency runner is a separate gate.
Creates a short-path private fixture for Windows and never opens writable Gold.
"""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import shutil
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT/'src'), str(Path(__file__).parent)]
from a2.config import atomic_json
from experiment import current, digest
from publication_readers import inspect_generation


def run(args):
    experiment = current(args.experiment).resolve()
    proof = json.loads((experiment/'runs'/args.trial/'geography_serving_probe.json').read_text())
    assert proof['passed'] and proof['source_copy_verified']
    alias = (experiment/proof['inspection_alias_relative_to_experiment']
             if proof.get('inspection_alias_relative_to_experiment') else Path(proof['inspection_alias']))
    assert alias.resolve().is_relative_to(experiment)
    files = ['articles.parquet', 'gold/batch/canonical.duckdb', 'gold/streaming/provisional.duckdb']
    hashes = {name: digest(alias/name) for name in files}
    pointer = json.loads((alias/'manifest.json').read_text(encoding='utf-8'))
    report = {'passed': False, 'trial': args.trial, 'input_sha256': hashes,
              'scope': 'Static native publication reader gate on existing benchmark Gold; not concurrent writers or performance'}
    try:
        with tempfile.TemporaryDirectory(prefix='role-publication-static-') as temporary:
            root = Path(temporary).resolve()
            assert root.parent == Path(tempfile.gettempdir()).resolve()
            generation = root/'dashboard_snapshots'/'fixture'
            generation.mkdir(parents=True)
            for name in files:
                destination = generation/name
                destination.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(alias/name, destination)
                assert digest(destination) == hashes[name]
            pointer['path'] = 'dashboard_snapshots/fixture'
            atomic_json(generation/'manifest.json', pointer)
            report['observed'] = inspect_generation(root, pointer)
            report['passed'] = True
    except BaseException as error:
        report['error'] = repr(error)
        raise
    finally:
        assert hashes == {name: digest(alias/name) for name in files}, 'Original benchmark fixture changed'
        report['finished_at'] = datetime.now(timezone.utc).isoformat()
        atomic_json(experiment/'publication_reader_static_gate.json', report)
        print(json.dumps(report), flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment', required=True)
    parser.add_argument('--trial', required=True)
    run(parser.parse_args())
