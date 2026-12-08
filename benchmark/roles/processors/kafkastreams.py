"""Ungated bounded Kafka Streams bridge, auxiliary private-file descriptors.

Kafka transactional records do not imply exactly-once external file/Python work.
Raw journal, global dedup, matching and publication remain owned by native Runtime.
"""
import json
from .flink import FlinkProcessor


class KafkaStreamsProcessor(FlinkProcessor):
    engine_name='kafkastreams'
    engine_mode='bounded Kafka Streams application with private file handoff per owner frame'

    def _run_java(self,root,requests,output,init,partitions):
        super()._run_java(root,requests,output,init,partitions)
        proof=json.loads((root/'kafkastreams_job.json').read_text(encoding='utf-8'))
        if proof['committed_partition_results']!=partitions or proof['parallelism']!=partitions:
            raise ValueError('Kafka Streams did not commit every logical partition')
        app=proof['application_id']
        if not app.startswith('role-sdk-') or proof['input_topic']!=app+'-in' or proof['output_topic']!=app+'-out':
            raise ValueError('Unexpected auxiliary Kafka topics')
        return proof
