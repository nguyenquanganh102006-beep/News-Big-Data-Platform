"""Persistent Structured Streaming row processor with executor-side real NLP.

The native owner still owns Kafka offsets, global dedup, matching and durable
publication. A file handoff feeds this per-owner query; no Kafka SQL connector
or distributed matching is claimed. Its checkpoint is per process epoch, not
the end-to-end recovery boundary (the existing journal is that boundary).
"""
from pathlib import Path
import tempfile
import threading
import time
from uuid import uuid4
from .spark import SparkProcessor


class StructuredProcessor(SparkProcessor):
    def __init__(self,partitions=2,timeout_seconds=1200,work_root='/work'):
        started=time.perf_counter()
        super().__init__(partitions)
        self.timeout_seconds=timeout_seconds
        self._temporary=tempfile.TemporaryDirectory(prefix='role-structured-',dir=work_root)
        self.directory=Path(self._temporary.name)
        self.input=self.directory/'input';self.input.mkdir()
        self._active=None
        self._lock=threading.Lock()
        self.stream_progress=[]
        self.spark.conf.set('spark.sql.streaming.stopTimeout','30000')
        source=self.spark.readStream.text(str(self.input))
        self.query=(source.writeStream.outputMode('append')
                    .option('checkpointLocation',str(self.directory/'checkpoint'))
                    .foreachBatch(self._consume).trigger(processingTime='100 milliseconds').start())
        self.startup_seconds=time.perf_counter()-started

    def _consume(self,batch,batch_id):
        with self._lock:
            job=self._active
        if job is None:
            raise RuntimeError('Unexpected Structured Streaming input without an active logical request')
        try:
            # foreachBatch coordinates on the driver; mapPartitions executes
            # the same classifier/extractor in Spark's Python executors.
            function=job['function']
            job['result']=(batch.repartition(job['partitions']).rdd
                           .map(lambda row:row['value']).mapPartitions(function).collect())
            job['batch_id']=batch_id
        except BaseException as error:
            job['error']=error
            raise
        finally:
            job['done'].set()

    def _run_partitions(self,encoded,function,partitions):
        job={'function':function,'partitions':partitions,'done':threading.Event()}
        with self._lock:
            if self._active is not None:
                raise RuntimeError('The owner must serialize logical processing requests')
            self._active=job
        name=uuid4().hex+'.jsonl'
        pending=self.directory/name
        started=time.perf_counter()
        try:
            with pending.open('w',encoding='utf-8') as stream:
                for record in encoded:
                    stream.write(record)
                    stream.write('\n')
            pending.replace(self.input/name)  # Only complete files become visible.
            deadline=time.monotonic()+self.timeout_seconds
            while not job['done'].wait(.25):
                exception=self.query.exception()
                if exception is not None:
                    raise RuntimeError(str(exception))
                if not self.query.isActive:
                    raise RuntimeError('Structured Streaming query stopped before returning rows')
                if time.monotonic()>deadline:
                    raise TimeoutError('Structured Streaming row request exceeded its deadline')
            if job.get('error') is not None:
                raise job['error']
            self.query.processAllAvailable()
            self.stream_progress.append({'batch_id':job['batch_id'],'input_rows':len(encoded),
                                         'duration_seconds':time.perf_counter()-started,
                                         'engine_progress':self.query.lastProgress})
            return job['result']
        finally:
            with self._lock:
                self._active=None

    def close(self):
        try:
            self.query.stop()
        finally:
            try:super().close()
            finally:self._temporary.cleanup()
