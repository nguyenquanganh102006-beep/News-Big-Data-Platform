"""Ungated Storm LocalCluster bridge. Not a deployed cluster or Kafka source."""
import json
from .flink import FlinkProcessor


class StormProcessor(FlinkProcessor):
    engine_name='storm'
    engine_mode='LocalCluster spout/bolt topology per owner frame with Python kernel'

    def _run_java(self,root,requests,output,init,partitions):
        super()._run_java(root,requests,output,init,partitions)
        proof=json.loads((root/'storm_job.json').read_text(encoding='utf-8'))
        if proof['mode']!='LocalCluster' or proof['acknowledged_partitions']!=partitions:
            raise ValueError('Storm did not acknowledge all logical partitions')
        if proof['parallelism']!=partitions:raise ValueError('Unexpected Storm parallelism')
        return proof
