"""Build immutable larger workloads from the frozen catalog, not live data."""
import argparse
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).parent))
from experiment import current, digest, representative_keys, RAW_FIELDS
import polars as pl
from a2.config import atomic_json
from streaming.message import normalize_article
from streaming.pipeline import clean_article


def build(args):
    experiment = current(args.experiment)
    provenance = json.loads((experiment/'dataset_manifest.json').read_text(encoding='utf-8'))
    reference_path = experiment/'datasets/reference_catalog.parquet'
    assert digest(reference_path) == provenance['reference']['sha256'], 'Frozen history changed'
    history = pl.read_parquet(reference_path)
    if history['article_key'].n_unique() != history.height:
        raise ValueError('Frozen reference must contain unique article keys')
    undated = history.filter(pl.col('pub_date').is_null())
    eligible = history if args.kind == 'W3' else history.filter(pl.col('pub_date').is_not_null())
    if args.kind == 'W4':
        eligible = eligible.filter((pl.col('accident_label') == 'accident') & ~pl.col('is_duplicate'))
        if args.size:
            raise ValueError('W4 uses all eligible frozen accident articles, not an arbitrary prefix')
    elif args.kind in ('W1', 'W2'):
        if args.size not in (10000, 50000):
            raise ValueError('Larger replay/backfill fixtures must be 10K or 50K')
        keys = representative_keys(eligible, args.size, args.seed)
        eligible = eligible.filter(pl.col('article_key').is_in(keys))
    elif args.size:
        raise ValueError('W3 must preserve full frozen history')
    selected = eligible.sort(['pub_date', 'article_key'], nulls_last=True)
    name = f'{args.kind}-{selected.height}-s{args.seed}-frozen-v1'
    target = experiment/'datasets'/name
    target.mkdir(exist_ok=False)
    selected.write_parquet(target/'reference.parquet')
    raw = selected.select([column for column in RAW_FIELDS if column in selected.columns])
    raw = raw.with_columns([pl.col(column).cast(pl.String) for column in
        ('pub_date', 'crawled_at', 'collected_at', 'system_created_at', '_body_observed_at', '_bronze_observed_at')
        if column in raw.columns])
    raw.write_parquet(target/'raw.parquet')
    invalid, mismatches, valid = [], [], []
    for index, (original, item) in enumerate(zip(selected['article_key'], raw.iter_rows(named=True))):
        try:
            actual = clean_article(normalize_article(item))['article_key']
            if actual != original:
                mismatches.append({'row': index, 'expected': original, 'actual': actual})
            else:
                valid.append(original)
        except (ValueError, TypeError) as error:
            invalid.append({'row': index, 'article_key': original, 'error': str(error)})
    atomic_json(target/'input_validation.json', {'valid_keys': valid, 'invalid_records': invalid,
                                                'identity_mismatches': mismatches})
    metadata = {'id': name, 'kind': args.kind, 'rows': raw.height, 'seed': args.seed,
                'raw_sha256': digest(target/'raw.parquet'), 'reference_sha256': digest(target/'reference.parquet'),
                'input_kind': provenance['input_kind'], 'raw_derived_columns_excluded': True,
                'source_snapshot': provenance['source_snapshot'], 'valid_input_rows': len(valid),
                'expected_invalid_rows': len(invalid), 'identity_mismatches': len(mismatches),
                'sources': selected['source'].n_unique(),
                'labels': selected.group_by('language', 'accident_label').len().to_dicts(),
                'date_min': str(selected['pub_date'].min()), 'date_max': str(selected['pub_date'].max()),
                'undated_full_history_rows': undated.height,
                'undated_policy': ('Preserved in raw; runner must account for quarantine separately from valid business rows.'
                                   if args.kind == 'W3' else 'Excluded explicitly from valid-business workload; retained in frozen full history and W3.'),
                'sampling': ('Proportional language/label quotas, seeded uniform within each stratum.'
                             if args.kind in ('W1', 'W2') else 'All frozen rows eligible for this workload; no sampling.'),
                'runner_requires_invalid_accounting': bool(invalid),
                'ready': not mismatches and (not invalid or args.kind == 'W3')}
    if 'content' in selected.columns:
        lengths = selected.select(pl.col('content').fill_null('').str.len_chars().alias('length'))['length']
        metadata['content_chars'] = {'p50': lengths.quantile(.5), 'p95': lengths.quantile(.95), 'max': lengths.max()}
    atomic_json(target/'manifest.json', metadata)
    print(json.dumps(metadata, ensure_ascii=False), flush=True)
    assert metadata['ready'], 'Invalid/mismatched input; preserve evidence and inspect fixture'


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment')
    parser.add_argument('--kind', choices=['W1', 'W2', 'W3', 'W4'], required=True)
    parser.add_argument('--size', type=int, default=0)
    parser.add_argument('--seed', type=int, default=20261201)
    build(parser.parse_args())
