"""Fault child. Terminate without invoking close, flushing, or consumer cleanup."""
import asyncio
import json
import os
import sys
from time import perf_counter

from .delivery import adapter, fixture
from .plans import Job


def die(**evidence):
    print(json.dumps(dict(time=perf_counter(), **evidence)), flush=True)
    os._exit(71)


async def crash(config, case):
    data = fixture(Job("Q6",case,"S",100,1),config)
    client = adapter(config)
    if case=="producer_crash":
        await client.publish(data.items[:10])
        # Leave one uncertain publication. Never report a buffered message as confirmed.
        if config["broker"] in ("kafka","redpanda"):
            client.after_enqueue = lambda:die(boundary="librdkafka-buffer")
        else:
            # Only this disposable process is patched. Kill after the transport
            # accepts the write, before reading a broker confirmation.
            original = asyncio.StreamWriter.write
            def transmit(writer, payload):
                original(writer,payload)
                if data.items[10][2] in payload:
                    die(boundary="socket-buffer")
            original_lines = asyncio.StreamWriter.writelines
            def transmit_many(writer, lines):
                packet = list(lines)
                original_lines(writer,packet)
                if data.items[10][2] in b"".join(packet):
                    die(boundary="socket-buffer")
            asyncio.StreamWriter.write = transmit
            asyncio.StreamWriter.writelines = transmit_many
        await client.publish(data.items[10:11])
        raise RuntimeError("Missed producer fault point")
    await client.subscribe(list(range(config["partitions"])),config["name"]+"-fault")
    rows = []
    while not rows:
        rows = await client.consume(10 if case!="reclaim" else 50,.25)
    ids = [data.validate(r) for r in rows]
    if case=="after_ack":
        await client.acknowledge(rows)
    die(ids=ids)


if __name__=="__main__":
    asyncio.run(crash(json.loads(sys.argv[1]),sys.argv[2]))
