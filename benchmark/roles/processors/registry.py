"""Explicit lazy engine selection; never changes the production NLP rules."""
from importlib import import_module

ENGINES={
    'spark':('spark','SparkProcessor','Spark executor row NLP; native owner retains global dedup, Kafka offsets, matching and publication'),
    'structured':('structured','StructuredProcessor','Persistent file-handoff Structured Streaming query with executor row NLP; native owner retains global dedup, Kafka offsets, matching and publication'),
    'flink':('flink','FlinkProcessor','Bounded Flink DataStream job per frame with Python NLP in map tasks; native owner retains global dedup, Kafka offsets, matching and publication'),
    'hadoop':('hadoop','HadoopProcessor','Local map-only MapReduce job per frame with Python NLP; not YARN/HDFS; native owner retains global dedup, Kafka offsets, matching and publication'),
}


def create(name):
    if name=='polars':
        return None,'Production Python/Polars; native global dedup, Kafka offsets, matching and publication'
    if name not in ENGINES:raise ValueError('Unknown processor: '+name)
    module,constructor,scope=ENGINES[name]
    return getattr(import_module(__package__+'.'+module),constructor)(),scope
