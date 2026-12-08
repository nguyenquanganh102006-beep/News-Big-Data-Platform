"""Gate a processor against the complete production Silver contract.

This is a functional gate, not a ranked throughput or end-to-end benchmark.
Use --processor inline to diagnose executor serialization without starting JVM.
"""
import argparse
import json
from itertools import zip_longest
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / 'src'), str(Path(__file__).parent)]
import polars as pl
from a2.config import atomic_json
from a2.state import CORE, observed_at, signature
from a2 import processing
from auxiliary import activate_frozen
from experiment import current, core_fingerprint, digest
from streaming.message import normalize_article
from streaming.pipeline import clean_article


def input_frame(raw, provenance):
    rows = []
    for item in raw.iter_rows(named=True):
        observed = observed_at(item, {'bronze_reference': provenance})
        clean = clean_article(normalize_article(item))
        row = {key: clean.get(key) for key in (*CORE, 'article_key', 'normalized_url', 'language')}
        row['pub_date'] = row['pub_date'].isoformat()
        row['content'] = row.get('content') or ''
        row['_bronze_observed_at'] = observed.isoformat() if observed else None
        row['_body_observed_at'] = row['_bronze_observed_at'] if row['content'] else None
        row['input_fingerprint'] = signature(row)
        rows.append(row)
    return pl.DataFrame(rows, infer_schema_length=None)


def compare(expected, actual):
    columns = sorted(expected.columns)
    if set(columns) != set(actual.columns):
        return {'passed': False, 'missing_columns': sorted(set(columns)-set(actual.columns)),
                'extra_columns': sorted(set(actual.columns)-set(columns))}
    def canonical(frame):
        for row in frame.sort('article_key').select(columns).iter_rows(named=True):
            if row.get('evidence_json'):
                row['evidence_json'] = json.loads(row['evidence_json'])
            yield row
    differences = []
    count = 0
    for left, right in zip_longest(canonical(expected), canonical(actual)):
        if left != right:
            count += 1
            if len(differences) < 100:
                differences.append({'article_key': (left or right)['article_key'],
                                    'fields': ['missing_row'] if left is None or right is None else
                                              [key for key in columns if left[key] != right[key]]})
    return {'passed': count == 0, 'expected_rows': expected.height, 'actual_rows': actual.height,
            'compared_columns': columns, 'different_rows': count, 'differences': differences,
            'difference_examples_limit': 100, 'comparison_scope': 'Every row compared; only diagnostic examples are capped'}


def run(args):
    experiment = current(args.experiment)
    frozen = json.loads((experiment/'checkpoints.json').read_text(encoding='utf-8'))
    assert core_fingerprint() == frozen['core_sha256'], 'Business source changed'
    annotations = activate_frozen(experiment)
    dataset = experiment/'datasets'/args.dataset
    metadata = json.loads((dataset/'manifest.json').read_text(encoding='utf-8'))
    assert digest(dataset/'raw.parquet') == metadata['raw_sha256']
    raw = pl.read_parquet(dataset/'raw.parquet')
    if args.limit:
        raw = raw.head(args.limit)
    frame = input_frame(raw, 'frozen-catalog-raw-fields/'+args.dataset)
    if args.unicode_fixture:
        changed=frame.to_dicts()
        changed[0]['content']=(changed[0].get('content') or '')+' first\u0085second\u2028third\u2029last'
        changed[0]['input_fingerprint']=signature(changed[0])
        frame=pl.DataFrame(changed,infer_schema_length=None)
    name = 'P1-'+args.processor+'-gate-'+datetime.now(timezone.utc).strftime('%H%M%S')+'-'+uuid4().hex[:6]
    trial = Path(args.work_root)/experiment.name/name
    trial.mkdir(parents=True)
    result = {'trial_id': name, 'processor': args.processor, 'status': 'running',
              'ranking_eligible': False, 'workload': args.dataset, 'limit': args.limit,
              'dataset_sha256': metadata['raw_sha256'], 'core_sha256': frozen['core_sha256'],
              'scope': 'Silver equivalence only; global dedup and event matching remain centralized'}
    result['unicode_fixture']=args.unicode_fixture
    if args.unicode_fixture:
        result['unicode_fixture_scope']='Synthetic first-row body suffix with U+0085/U+2028/U+2029; full raw fixture file unchanged. Expected/candidate full outputs compared.'
    adapter = None
    try:
        started = time.perf_counter()
        expected, _ = processing.prepare(frame, trial/'reference', annotations=annotations, enrich=False)
        result['reference_seconds'] = time.perf_counter()-started
        if args.processor in ('spark', 'structured', 'flink', 'hadoop', 'storm', 'kafkastreams'):
            if args.processor in ('storm','kafkastreams'):
                from processors.sdk_registry import create
                adapter,result['engine_scope']=create(args.processor)
            elif args.processor == 'hadoop':
                from processors.hadoop import HadoopProcessor
                adapter = HadoopProcessor()
                result['engine_scope'] = 'Local map-only MapReduce job per frame, Python NLP in maps; not YARN/HDFS; global dedup/matching and journal unchanged'
            elif args.processor == 'flink':
                from processors.flink import FlinkProcessor
                adapter = FlinkProcessor()
                result['engine_scope'] = 'Bounded Flink DataStream job per frame, Python child in map tasks; global dedup/matching and journal unchanged'
            elif args.processor == 'structured':
                from processors.structured import StructuredProcessor
                adapter = StructuredProcessor()
                result['engine_scope'] = 'Persistent Structured Streaming query, file handoff, executor row NLP; owner journal/global dedup/matching unchanged'
            else:
                from processors.spark import SparkProcessor
                adapter = SparkProcessor()
        else:
            # Execute exactly the serialization boundary of a Spark partition,
            # without claiming that a Spark JVM/task was exercised.
            from processors.spark_exec import process_partition
            from events.adapter import json_text
            tagged = processing.history_duplicates(frame)
            output = []
            for part in tagged.partition_by('language'):
                output.extend(process_partition(iter(json_text(row) for row in part.to_dicts()),
                                                annotations, str(processing.REVIEW), processing.version()))
            rows = [json.loads(value) for value in output]
            dates = dict(zip(tagged['article_key'], tagged['pub_date']))
            for row in rows:
                row['pub_date'] = dates[row['article_key']]
            actual = pl.DataFrame(rows, infer_schema_length=None,
                                  schema_overrides={'pub_date': tagged.schema['pub_date']})
        if adapter:
            started = time.perf_counter()
            actual, _ = adapter.prepare(frame, trial/'candidate', annotations=annotations, enrich=False)
            result['candidate_seconds'] = time.perf_counter()-started
        result['fresh'] = compare(expected, actual)
        assert result['fresh']['passed'], 'Fresh processor output differs'
        if adapter:
            expected_cached, _ = processing.prepare(frame.reverse(), trial/'reference',
                                                     annotations=annotations, enrich=False)
            cached, _ = adapter.prepare(frame.reverse(), trial/'candidate', annotations=annotations, enrich=False)
            result['cached_reordered'] = compare(expected_cached, cached)
            assert result['cached_reordered']['passed'], 'Cache/reordered processor output differs'
            result['calls'] = adapter.calls
            result['startup_seconds'] = adapter.startup_seconds
            if args.processor == 'structured':
                # Force a second real microbatch, rather than mistaking the
                # all-cache-hit pass for proof that a persistent query works.
                changed = frame.to_dicts()
                suffix = ' Bản tin kiểm tra cập nhật.'
                changed[0]['description'] = (changed[0].get('description') or '')+suffix
                changed[0]['input_fingerprint'] = signature(changed[0])
                updated = pl.DataFrame(changed, infer_schema_length=None)
                expected_updated, _ = processing.prepare(updated, trial/'reference', annotations=annotations, enrich=False)
                actual_updated, _ = adapter.prepare(updated, trial/'candidate', annotations=annotations, enrich=False)
                result['updated_input'] = compare(expected_updated, actual_updated)
                result['synthetic_update'] = {'article_key': changed[0]['article_key'],
                                             'description_suffix': suffix,
                                             'input_fingerprint': changed[0]['input_fingerprint'],
                                             'scope': 'Isolated component update fixture; frozen raw parquet unchanged'}
                assert result['updated_input']['passed'], 'Persistent query differs on changed input'
                assert len(adapter.stream_progress) >= 2, 'No second real Structured Streaming microbatch observed'
            if hasattr(adapter,'stream_progress'):
                result['structured_streaming_progress'] = adapter.stream_progress
            if hasattr(adapter,'engine_jobs'):
                result['engine_jobs'] = adapter.engine_jobs
        result['status'] = 'passed'
    except BaseException as error:
        result.update(status='failed', error=repr(error))
        raise
    finally:
        cleanup_error = None
        if adapter:
            try:
                adapter.close()
            except BaseException as error:
                cleanup_error = error
                result.update(status='failed', cleanup_error=repr(error))
        result['business_source_unchanged'] = core_fingerprint() == frozen['core_sha256']
        atomic_json(trial/'processor_validation.json', result)
        target = experiment/'processor_checks'/name
        target.mkdir(parents=True)
        atomic_json(target/'processor_validation.json', result)
        print(json.dumps(result, default=str), flush=True)
        if cleanup_error is not None:
            raise RuntimeError('Processor shutdown failed; evidence preserved') from cleanup_error
        if not result['business_source_unchanged']:
            raise RuntimeError('Processor gate invalidated by changed business source')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment', required=True)
    parser.add_argument('--dataset', default='W0-500-s20261201-dated-v1')
    parser.add_argument('--processor', choices=['spark', 'structured', 'flink', 'hadoop', 'storm', 'kafkastreams', 'inline'], default='spark')
    parser.add_argument('--limit', type=int, default=0)
    parser.add_argument('--work-root', default='/work')
    parser.add_argument('--unicode-fixture',action='store_true')
    run(parser.parse_args())
