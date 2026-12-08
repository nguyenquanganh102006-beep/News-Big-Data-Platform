"""Rebuild both Gold projections from transport-bypass Silver and compare facts.

Run outside measured trials, sequentially. A passed row-count check alone is
insufficient: this gate checks members, aggregates, assignments and reviews.
"""
import argparse
import json
import sys
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT/'src'), str(Path(__file__).parent)]
import polars as pl
from a2.config import atomic_json
from a2.projection import canonical_projection, stream_projection
from auxiliary import activate_frozen
from event_equivalence import compare_gold
from experiment import core_fingerprint


def align_optional_cache_columns(reference, actual):
    extras = set(actual.columns)-set(reference.columns)
    absent = set(reference.columns)-set(actual.columns)
    assert extras <= {'body_fetch_status', 'body_fetch_url'}, f'Unexpected extra Silver fields: {extras}'
    assert absent <= {'body_fetch_status', 'body_fetch_url'}, f'Unexpected missing Silver fields: {absent}'
    for name in sorted(extras):
        assert actual[name].null_count() == actual.height, f'Nonempty metadata differs: {name}'
        reference = reference.with_columns(pl.lit(None, dtype=actual.schema[name]).alias(name))
    for name in sorted(absent):
        assert reference[name].null_count() == reference.height, f'Nonempty metadata missing: {name}'
        reference = reference.drop(name)
    return reference, {'added': sorted(extras), 'removed': sorted(absent)}


def run(args):
    trial = Path(args.trial).resolve()
    assert trial.is_relative_to((ROOT/'data_artifacts/architecture_benchmark').resolve())
    result = json.loads((trial/'result.json').read_text(encoding='utf-8'))
    assert result['status'] == 'passed'
    assert result['core_sha256'] == core_fingerprint()
    activate_frozen(trial.parents[1])
    reference = trial/'direct_reference'
    gate = json.loads((trial/'direct_reference_validation.json').read_text(encoding='utf-8'))
    assert gate['passed'], 'Silver reference must pass first'
    catalog = pl.read_parquet(reference/'catalog.parquet')
    work = Path(args.work_root)/trial.parents[1].name/'gold_checks'/uuid4().hex
    work.mkdir(parents=True)
    actual_catalog = pl.read_parquet(trial/'silver/catalog.parquet')
    # Production prepare's cache path explicitly adds OUTPUT columns with
    # old.get(name). With enrichment disabled, these two optional metadata
    # columns can be absent on the first pass and null on later passes. They
    # carry no fetched body facts. Align their schema before repository hashes
    # the complete payload; do not suppress arbitrary fingerprint differences.
    catalog, extras = align_optional_cache_columns(catalog, actual_catalog)
    from processor_check import compare
    full_silver = compare(catalog, actual_catalog)
    atomic_json(work/'full_silver_validation.json', full_silver)
    assert full_silver['passed'], 'Full Silver differs beyond optional null cache columns'
    paths = {}
    for source in catalog['source'].unique():
        path = work/'silver_reference'/f'{source}.parquet'
        path.parent.mkdir(exist_ok=True)
        catalog.filter((pl.col('source') == source) & ~pl.col('is_duplicate') &
                       (pl.col('accident_label') == 'accident')).write_parquet(path)
        paths[source] = path
    canonical_projection(paths, work/'canonical.duckdb')
    stream_projection(paths, catalog, work/'provisional.duckdb')
    report = {'batch': compare_gold(work/'canonical.duckdb', trial/'canonical.duckdb', 'canonical_'),
              'stream': compare_gold(work/'provisional.duckdb', trial/'provisional.duckdb', 'provisional_'),
              'full_silver_gate': full_silver['passed'],
              'optional_null_cache_columns_added_to_reference': extras['added'],
              'optional_null_cache_columns_removed_from_reference': extras['removed'],
              'scope': 'Final deterministic Gold equivalence; not intermediate revision or crash recovery proof',
              'work': str(work)}
    report['passed'] = all(report[mode]['passed'] for mode in ('batch', 'stream'))
    atomic_json(trial/'gold_reference_validation.json', report)
    print(json.dumps({key: value if key not in ('batch', 'stream') else
                      {name: detail for name, detail in value.items() if name != 'differences'}
                      for key, value in report.items()}, default=str), flush=True)
    assert report['passed'], 'Gold reference differs; see gold_reference_validation.json'


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('trial')
    parser.add_argument('--work-root', default='/work')
    run(parser.parse_args())
