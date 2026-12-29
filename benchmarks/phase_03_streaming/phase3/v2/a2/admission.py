"""Open-loop release on one or several Kafka partitions."""
import json
from time import perf_counter,sleep,time
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from phase3.producer import BOOTSTRAP, TOPIC_CONFIG


class Release:
    def __init__(self,name,partitions):
        self.name,self.partitions = name,partitions
        admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP)
        try:
            admin.create_topics([NewTopic(name,partitions,1,topic_configs=TOPIC_CONFIG)])
        finally:
            admin.close()
        self.client = KafkaProducer(bootstrap_servers=BOOTSTRAP,acks="all",linger_ms=0,
                                    retries=5,max_in_flight_requests_per_connection=1,
                                    max_request_size=8388608)
        if len(self.client.partitions_for(name))!=partitions:
            raise RuntimeError("partition count")
        self.sent = []
        self.paths = []

    def send(self,rows,offset,plan):
        self.sent,self.paths = [],[]
        deadline = perf_counter()
        pending = []
        for i,row in enumerate(rows):
            key = row["article_key"]
            p = row.get("_partition",int(key[:8],16))%self.partitions
            if plan.get("delays"):
                deadline += plan["delays"][i]
            elif i and plan.get("rate"):
                deadline += 1/plan["rate"]
            delay = deadline-perf_counter()
            if delay>0:
                sleep(delay)
            t = time()
            pair = [t,None]
            self.sent.append(pair)
            self.paths.append(p)
            payload = json.dumps(dict(benchmark_run_id=self.name,sequence_number=i+offset,
                message_id=key,article_id=key,producer_send_time=t,original_event_time=row["published_at"],
                original_crawl_time=row["captured_at"],article=row["article"],bronze_reference=row["id"])).encode()
            f = self.client.send(self.name,partition=p,key=key.encode(),value=payload)
            f.add_callback(lambda metadata,item=pair:item.__setitem__(1,time()))
            pending.append(f)
        self.client.flush(timeout=120)
        self.acks = [(m.partition,m.offset) for m in (f.get(timeout=20) for f in pending)]
        return self.sent

    def close(self):
        self.client.close(timeout=10)
