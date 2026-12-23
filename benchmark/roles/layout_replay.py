"""Load a previously checked P2 snapshot for a private, closed-watermark replay."""
import json
from pathlib import Path
import re
import time

import polars as pl
import pyarrow.fs as fs
from experiment import digest
from file_formats import logical_digest
from raw_layout import ParquetLayout


def read_checked(store, proof):
    start = time.perf_counter()
    table, scan = store.read(verify_bytes=True)
    converted = pl.from_arrow(table)
    read_seconds = time.perf_counter() - start
    if (table.num_rows != proof['input_rows'] or scan != proof['full_read_proof']
            or len(scan['opened']) != proof['files']):
        raise ValueError('Different partition inventory or row count')
    logical = logical_digest(converted.to_arrow())
    if logical != proof['logical_sha256'] or logical != proof['input_logical_sha256']:
        raise ValueError('Snapshot values or replay order changed')
    return converted, dict(verified_read_seconds=read_seconds, logical_sha256=logical,
                           files=proof['files'], output_bytes=proof['output_bytes'],
                           logical_check_seconds=time.perf_counter() - start - read_seconds)


def load(experiment, dataset, source, args):
    name = args.layout_trial
    if not re.fullmatch(r'P2-layout-(local|hdfs)-[0-9]{6}-[a-f0-9]{6}', name):
        raise ValueError('Unknown layout trial')
    path = experiment / 'layout_checks' / name / 'layout_validation.json'
    if digest(path) != args.layout_sha256:
        raise ValueError('Original layout report changed')
    proof = json.loads(path.read_bytes())
    backend = proof['candidate']
    if (backend not in ('local', 'hdfs') or proof['trial_id'] != name or proof['status'] != 'passed'
            or proof['dataset_sha256'] != dataset['raw_sha256'] or proof['dataset'] != args.dataset
            or proof['core_sha256'] != source or proof['input_rows'] != dataset['rows']
            or not proof['all_values_nulls_and_replay_order_preserved']
            or not proof['production_pointer_unchanged'] or not proof['business_source_unchanged']):
        raise ValueError('Invalid source layout')
    base = '/work' if backend == 'local' else '/role-benchmark'
    root = f'{base}/{experiment.name}/{name}'
    if proof['work_path'] != root:
        raise ValueError('Layout outside private benchmark volume')
    start = time.perf_counter()
    storage = (fs.LocalFileSystem() if backend == 'local' else
               fs.HadoopFileSystem('namenode', 8020, user='root', replication=1))
    setup = time.perf_counter() - start
    raw, metrics = read_checked(ParquetLayout(storage, root), proof)
    metrics.update(backend=backend, origin=name, report_sha256=args.layout_sha256,
                   filesystem_setup_seconds=setup, shard_rows=proof['shard_rows'])
    return raw, metrics
