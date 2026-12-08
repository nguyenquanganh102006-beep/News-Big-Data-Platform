"""Validate proof rejection only; these mocks do not prove SDK execution."""
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'benchmark/roles'))
from processors.flink import FlinkProcessor
from processors.storm import StormProcessor
from processors.kafkastreams import KafkaStreamsProcessor


class SDKProofs(unittest.TestCase):
    def test_storm_requires_all_acknowledged_partitions(self):
        with tempfile.TemporaryDirectory() as directory,patch.object(FlinkProcessor,'_run_java',return_value={}):
            root=Path(directory)
            adapter=StormProcessor.__new__(StormProcessor)
            path=root/'storm_job.json'
            path.write_text(json.dumps({'mode':'LocalCluster','acknowledged_partitions':1,'parallelism':2}))
            with self.assertRaises(ValueError):adapter._run_java(root,None,None,None,2)
            path.write_text(json.dumps({'mode':'LocalCluster','acknowledged_partitions':2,'parallelism':2}))
            self.assertEqual(adapter._run_java(root,None,None,None,2)['acknowledged_partitions'],2)

    def test_streams_requires_committed_results_and_private_topics(self):
        with tempfile.TemporaryDirectory() as directory,patch.object(FlinkProcessor,'_run_java',return_value={}):
            root=Path(directory);adapter=KafkaStreamsProcessor.__new__(KafkaStreamsProcessor)
            path=root/'kafkastreams_job.json'
            proof={'application_id':'role-sdk-test','input_topic':'role-sdk-test-in',
                   'output_topic':'role-sdk-test-out','parallelism':2,'committed_partition_results':2}
            path.write_text(json.dumps(proof))
            self.assertEqual(adapter._run_java(root,None,None,None,2),proof)
            for override in ({'output_topic':'production-news'},{'committed_partition_results':1}):
                path.write_text(json.dumps(dict(proof,**override)))
                with self.assertRaises(ValueError):adapter._run_java(root,None,None,None,2)


if __name__=='__main__':unittest.main()
