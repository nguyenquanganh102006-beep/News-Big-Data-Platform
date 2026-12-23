"""Serialization contract tests; real JVM execution is a separate W0 gate."""
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
import polars as pl
from a2.processing import prepare
from benchmark.roles.processor_check import input_frame, compare
from benchmark.roles.processors.spark import SparkProcessor


class InlineRDD:
    def __init__(self, values):
        self.values = values

    def mapPartitions(self, function):
        self.values = list(function(iter(self.values)))
        return self

    def collect(self):
        return self.values


class InlineContext:
    def broadcast(self, value):
        return SimpleNamespace(value=value, destroy=lambda: None)

    def parallelize(self, values, _partitions):
        return InlineRDD(values)


class SparkContractTests(unittest.TestCase):
    def test_multiple_blocks_preserve_global_duplicates_and_short_tail(self):
        raw = pl.DataFrame([dict(source='vnexpress', title='Hai xe tải va chạm tại Hà Nội',
                                 description='Vụ tai nạn xảy ra trên đường Nguyễn Trãi.', content='',
                                 link=f'https://vnexpress.net/article-{i}.html',
                                 pub_date='2026-11-30T03:05:06+00:00') for i in range(5)])
        frame = input_frame(raw,'isolated-unit-fixture')
        adapter = SparkProcessor.__new__(SparkProcessor)
        adapter.spark = SimpleNamespace(sparkContext=InlineContext())
        adapter.transport_rows, adapter.partitions, adapter.calls = 2, 2, []
        with TemporaryDirectory() as directory:
            root = Path(directory)
            for current in (frame,frame.reverse()):
                expected,_ = prepare(current,root/'reference',enrich=False)
                actual,_ = adapter.prepare(current,root/'candidate',enrich=False)
                self.assertTrue(compare(expected,actual)['passed'])
            self.assertEqual([entry['dirty'] for entry in adapter.calls],[5,0])

    def test_real_row_kernel_preserves_string_and_datetime_dates_through_ipc_and_cache(self):
        raw = pl.DataFrame([dict(source='vnexpress', title='Hai xe tải va chạm tại Hà Nội, một người chết',
                                description='Vụ tai nạn xảy ra sáng nay trên đường Nguyễn Trãi.', content='',
                                link='https://vnexpress.net/test-contract-123.html', pub_date='2026-11-30T03:05:06+00:00')])
        frame = input_frame(raw, 'isolated-unit-fixture')
        for date_type in ('string', 'datetime'):
            with self.subTest(date_type=date_type), TemporaryDirectory() as directory:
                current = frame if date_type == 'string' else frame.with_columns(
                    pl.col('pub_date').str.to_datetime(time_zone='UTC'))
                adapter = SparkProcessor.__new__(SparkProcessor)
                adapter.spark = SimpleNamespace(sparkContext=InlineContext())
                adapter.partitions, adapter.calls = 2, []
                root = Path(directory)
                expected, _ = prepare(current, root/'reference', enrich=False)
                actual, _ = adapter.prepare(current, root/'candidate', enrich=False)
                self.assertEqual(actual.schema['pub_date'], expected.schema['pub_date'])
                self.assertTrue(compare(expected, actual)['passed'])
                expected, _ = prepare(current.reverse(), root/'reference', enrich=False)
                actual, _ = adapter.prepare(current.reverse(), root/'candidate', enrich=False)
                self.assertTrue(compare(expected, actual)['passed'])
                self.assertEqual(adapter.calls[-1]['dirty'], 0)
