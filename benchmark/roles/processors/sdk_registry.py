"""Additional ungated candidates, separate from the running cohort registry."""
from .registry import create as existing


def create(name):
    if name=='storm':
        from .storm import StormProcessor
        return StormProcessor(),'Storm LocalCluster spout/bolt Python NLP; native journal/global dedup/matching/publication'
    if name=='kafkastreams':
        from .kafkastreams import KafkaStreamsProcessor
        return KafkaStreamsProcessor(),'Bounded Kafka Streams with private file handoff and Python NLP; native journal/global dedup/matching/publication'
    return existing(name)
