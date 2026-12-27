"""One Kafka partition and open-loop release schedule shared across Phase 3."""
import json
from time import perf_counter, sleep, time

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic


BOOTSTRAP = "kafka:9092"
TOPIC_CONFIG = {"retention.ms":"86400000", "max.message.bytes":"8388608",
                "cleanup.policy":"delete", "compression.type":"uncompressed"}


def record(corpus, index):
    if isinstance(index, int):
        return corpus["stream"][index]
    return corpus[{"c":"controls", "p":"pilot"}[index[0]]][int(index[1:])]


class Producer:
    def __init__(self, topic, corpus):
        self.topic = topic
        self.corpus = corpus
        self.sent = []
        admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP, client_id="phase3-topic")
        try:
            # A reused topic would invalidate offset 0 and the initial state.
            if topic in admin.list_topics():
                raise ValueError("Phase 3 requires a fresh topic per run")
            admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1,
                                          topic_configs=TOPIC_CONFIG)], timeout_ms=30000)
        finally:
            admin.close()
        self.kafka = KafkaProducer(bootstrap_servers=BOOTSTRAP, client_id="phase3-replay",
                                   acks="all", compression_type=None, linger_ms=0,
                                   retries=5, max_in_flight_requests_per_connection=1,
                                   max_request_size=8388608, max_block_ms=60000,
                                   value_serializer=lambda m: json.dumps(
                                       m, ensure_ascii=False, allow_nan=False,
                                       separators=(",", ":")).encode("utf8"))
        if self.kafka.partitions_for(topic) != {0}:
            self.close()
            raise RuntimeError("unexpected Kafka topic partition configuration")

    def send(self, run_id, scenario):
        self.sent = []
        pending = []
        times = []
        deadline = perf_counter()
        for seq, (index, delay) in enumerate(zip(scenario["indices"], scenario["delays"], strict=True)):
            row = record(self.corpus, index)
            key = row["article_key"]
            deadline += delay
            remaining = deadline - perf_counter()
            if remaining > 0:
                sleep(remaining)
            stamp = time()
            self.sent.append(stamp)
            pair = [stamp, None]
            times.append(pair)
            message = dict(benchmark_run_id=run_id, message_id=key, article_id=key,
                           original_event_time=row["published_at"], original_crawl_time=row["captured_at"],
                           producer_send_time=stamp, sequence_number=seq, payload=row["article"])
            future = self.kafka.send(self.topic, key=key.encode("utf8"), value=message)
            future.add_callback(lambda metadata, out=pair: out.__setitem__(1, time()))
            pending.append(future)
        # Drain only after the last scheduled release. An error invalidates the run.
        self.kafka.flush(timeout=120)
        for future in pending:
            future.get(timeout=30)
        if any(ack is None for _,ack in times):
            raise RuntimeError("missing producer acknowledgement timestamp")
        return times

    def close(self):
        self.kafka.close(timeout=30)
