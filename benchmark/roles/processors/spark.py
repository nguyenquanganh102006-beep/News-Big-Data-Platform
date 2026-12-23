"""Parallel Spark row NLP with global production dedup and driver matching.

The same Python prepare runs inside executors for cache misses. No hash-only
substitute is used. Global TF-IDF and final matching remain centralized and
must be reported as such in performance conclusions.
"""
import json,time
from pathlib import Path

import polars as pl


from .partition import PartitionProcessor


class SparkProcessor(PartitionProcessor):
    def __init__(self,partitions=2):
        from pyspark.sql import SparkSession
        started=time.perf_counter()
        self.spark=(SparkSession.builder.master(f'local[{partitions}]').appName('news-role-business-nlp')
                    .config('spark.driver.memory','1g').config('spark.executor.memory','512m')
                    .config('spark.sql.shuffle.partitions',str(partitions))
                    .config('spark.python.worker.reuse','true').config('spark.ui.enabled','false').getOrCreate())
        self.spark.sparkContext.setLogLevel('WARN')
        self.spark.sparkContext.addPyFile(str(Path(__file__).with_name('spark_exec.py')))
        self.partitions=partitions;self.startup_seconds=time.perf_counter()-started
        self.transport_rows=8192
        self.calls=[]

    def _run_partitions(self,encoded,function,partitions):
        return self.spark.sparkContext.parallelize(encoded,partitions).mapPartitions(function).collect()

    def _execute(self,encoded,annotations,review_path,stamp,partitions):
        import sys
        sys.path.insert(0,str(Path(__file__).parent))
        from spark_exec import process_partition
        broadcast=self.spark.sparkContext.broadcast(annotations)
        try:
            return self._run_partitions(encoded,
                lambda iterator:process_partition(iterator,broadcast.value,review_path,stamp),partitions)
        finally:broadcast.destroy()

    def close(self):self.spark.stop()
