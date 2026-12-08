"""Relevant processor source/JAR identities for version-stable live series."""
import json

FILES={
    'polars':set(),
    'spark':{'partition.py','spark.py','spark_exec.py'},
    'structured':{'partition.py','spark.py','spark_exec.py','structured.py'},
    'flink':{'partition.py','flink.py','row_server.py','spark_exec.py'},
    'hadoop':{'partition.py','flink.py','hadoop.py','row_server.py','spark_exec.py'},
    'storm':{'partition.py','flink.py','storm.py','row_server.py','spark_exec.py','sdk_registry.py'},
    'kafkastreams':{'partition.py','flink.py','kafkastreams.py','row_server.py','spark_exec.py','sdk_registry.py'},
}


def identity(result):
    engine=result['processor']
    if engine not in FILES:raise ValueError('Unknown processor identity scope')
    recorded=result.get('processor_source_sha256',{})
    required=set(FILES[engine])
    if engine=='flink' and 'row_file_server.py' in recorded:required.add('row_file_server.py')
    if not required.issubset(recorded):raise ValueError('Missing processor source provenance')
    output={name:recorded[name] for name in sorted(required)}
    if not all(isinstance(checksum,str) and len(checksum)==64 for checksum in output.values()):
        raise ValueError('Invalid processor source fingerprint')
    if engine in ('flink','hadoop','storm','kafkastreams'):
        checksum=result.get('engine_jar_sha256')
        if not isinstance(checksum,str) or len(checksum)!=64:raise ValueError('Missing engine JAR provenance')
        output['engine_jar']=checksum
    return output


def stable(trials):
    return bool(trials) and len({json.dumps(row['processor_identity'],sort_keys=True) for row in trials})==1
