"""One librdkafka client per producer/consumer. Manual ownership, explicit group offsets."""
import asyncio
from time import perf_counter
import re


class Adapter:
    def __init__(self,config):
        self.c = config
        self.name = config["name"]
        if not re.fullmatch("p5-[a-z0-9-]+",self.name):
            raise ValueError("unsafe topic")
        self.base = {"bootstrap.servers":config["broker"]+":9092"}
        self.reader = self.writer = None

    def admin(self):
        from confluent_kafka.admin import AdminClient
        return AdminClient(self.base)

    async def create(self):
        from confluent_kafka.admin import NewTopic
        def setup():
            settings = {"retention.ms":"86400000","segment.bytes":"67108864","cleanup.policy":"delete"}
            if self.c["broker"]=="kafka" and self.c["profile"]=="durable":
                settings["flush.messages"]="1"
            topic = NewTopic(self.name,self.c["partitions"],1,config=settings)
            client = self.admin()
            client.create_topics([topic])[self.name].result(45)
        await asyncio.to_thread(setup)

    async def delete(self):
        def drop():
            admin = self.admin()
            admin.delete_topics([self.name])[self.name].result(45)
        await asyncio.to_thread(drop)

    def _open(self):
        from confluent_kafka import Producer
        if self.writer is None:
            self.writer = Producer({**self.base,"enable.idempotence":True,"acks":"all",
                "message.max.bytes":8388608,"linger.ms":self.c["linger_ms"],
                "batch.size":self.c["batch_bytes"],"compression.type":self.c["compression"],
                "delivery.timeout.ms":60000,"max.in.flight.requests.per.connection":5})

    async def connect_writer(self):
        def connect():
            self._open()
            self.writer.list_topics(self.name,timeout=30)
        await asyncio.to_thread(connect)

    def _produce(self,items):
        self._open()
        results = [None]*len(items)
        errors = []
        def confirmed(i,err):
            if err:
                errors.append(str(err))
            results[i] = perf_counter()
        for i,(shard,key,value) in enumerate(items):
            self.writer.produce(self.name,key=key,value=value,partition=shard,
                                on_delivery=lambda error,msg,idx=i:confirmed(idx,error))
        if hasattr(self,"after_enqueue"):
            self.after_enqueue()
        if self.writer.flush(65) or errors or None in results:
            raise RuntimeError(f"unconfirmed publication {errors[:1]}")
        return results

    async def publish(self,items):
        return await asyncio.to_thread(self._produce,items)

    async def subscribe(self,shards,group):
        from confluent_kafka import Consumer,TopicPartition,OFFSET_BEGINNING
        def setup():
            self.reader = Consumer({**self.base,"group.id":group,"enable.auto.commit":False,
                "enable.auto.offset.store":False,"auto.offset.reset":"earliest",
                "fetch.max.bytes":max(self.c["fetch"],8388608),
                "fetch.message.max.bytes":self.c["fetch"],"fetch.wait.max.ms":25})
            positions = self.reader.committed([TopicPartition(self.name,p) for p in shards],timeout=30)
            for tp in positions:
                if tp.error:
                    raise RuntimeError(str(tp.error))
                if tp.offset<0:
                    tp.offset = OFFSET_BEGINNING
            self.reader.assign(positions)
        await asyncio.to_thread(setup)

    async def consume(self,limit,timeout):
        def poll():
            # consume(N, timeout) can wait the full timeout for a sparse batch.
            first = self.reader.poll(timeout)
            if first is None:
                return []
            return [first]+(self.reader.consume(limit-1,0) if limit>1 else [])
        rows = await asyncio.to_thread(poll)
        result = []
        for row in rows:
            if row.error():
                raise RuntimeError(str(row.error()))
            result.append((row.partition(),row.key(),row.value(),row.offset()))
        return result

    async def acknowledge(self,records):
        from confluent_kafka import TopicPartition
        offsets = {p:o+1 for p,_,_,o in records}
        committed = await asyncio.to_thread(self.reader.commit,
            offsets=[TopicPartition(self.name,p,o) for p,o in offsets.items()],asynchronous=False)
        if any(tp.error for tp in committed):
            raise RuntimeError("offset commit failed")

    async def close(self):
        if self.reader:
            await asyncio.to_thread(self.reader.close)
            self.reader = None
        if self.writer:
            await asyncio.to_thread(self.writer.flush,10)
            self.writer = None
