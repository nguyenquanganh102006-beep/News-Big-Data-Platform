"""One asyncio event loop, independent rate schedule and explicit per-shard owners."""
import asyncio
from contextlib import AsyncExitStack
import json
import sys
from time import perf_counter as clock

from .delivery import adapter, Ledger, Dataset
from .resource_monitor import Monitor, restart_broker, storage_bytes


def offsets(case, data):
    if case == "trace":
        return [x-data.trace[0] for x in data.trace]
    if case == "pressure":
        return [i/10 if i<100 else 10+(i-100)/100 if i<1100 else 20+(i-1100)/10
                for i in range(len(data.items))]
    rate = {"high":10, "burst":100, "stress":1000}.get(case)
    return [i/rate if rate else 0 for i in range(len(data.items))]


async def send(clients, ledger, times, batch, begin=0):
    buckets = [[] for _ in clients]
    for i,t in enumerate(times,begin):
        ledger.due[i] = t
        buckets[ledger.data.routing[i][0]%len(clients)].append(i)

    async def worker(client, ids):
        j = 0
        while j<len(ids):
            wait = ledger.due[ids[j]]-clock()
            if wait>0:
                await asyncio.sleep(wait)
            now = clock()
            k = j+1
            while k<min(j+batch,len(ids)) and ledger.due[ids[k]]<=now:
                k += 1
            chunk = ids[j:k]
            ledger.sent.update(dict.fromkeys(chunk, now))
            ack = await client.publish([ledger.data.items[i] for i in chunk])
            if len(ack)!=len(chunk) or any(t<now for t in ack):
                raise RuntimeError("unconfirmed batch")
            ledger.confirmed.update(zip(chunk,ack))
            j = k

    async with asyncio.TaskGroup() as tg:
        for c,b in zip(clients,buckets):
            tg.create_task(worker(c,b))


async def read(client, ledger, target, batch, pressure=None, partial=False):
    seen = set()
    last = clock()
    while len(seen)<target:
        limited = pressure is not None and 10<=clock()-pressure<20
        rows = await client.consume(1 if limited else min(batch,target-len(seen)),.05)
        if not rows:
            if clock()-last>30:
                raise TimeoutError("delivery stalled")
            continue
        now = clock()
        ids = ledger.receive(rows,now)
        if limited:
            await asyncio.sleep(.05)
        try:
            await client.acknowledge(rows)
        except Exception:
            ledger.failed_ack += len(rows)
            raise
        ledger.committed.update(dict.fromkeys(ids,clock()))
        seen.update(ids)
        if len(seen)>target or ledger.duplicates>ledger.n:
            raise ValueError("unexpected delivery count")
        last = clock()
    if not partial:
        extra = await client.consume(batch,.25)
        if extra:
            ledger.receive(extra,clock())
            raise ValueError("trailing messages")
        if hasattr(client,"pending") and await client.pending():
            raise ValueError("outstanding delivery")
    return len(seen)


async def subscriber(config, group, stack, shards=None):
    c = adapter(config)
    stack.push_async_callback(c.close)
    await c.subscribe(list(range(config["partitions"])) if shards is None else shards,
                      config["name"]+"-"+group)
    return c


def verify_prefix(ledger):
    # No global order is required across shards. Each shard must start at zero.
    for shard in {item[0] for item in ledger.data.routing}:
        actual = [i for i in ledger.committed if ledger.data.routing[i][0]==shard]
        expected = [i for i,item in enumerate(ledger.data.routing) if item[0]==shard]
        if actual != expected[:len(actual)]:
            raise ValueError("replay skipped or reordered a shard prefix")


async def replay(config, book, batch):
    n = book.n
    cut = max(1,n//4)
    async with AsyncExitStack() as s:
        client = await subscriber(config,"checkpoint",s)
        await read(client,book,cut,batch,partial=True)
        verify_prefix(book)
    async with AsyncExitStack() as s:
        client = await subscriber(config,"checkpoint",s)
        await read(client,book,n-cut,batch)
        book.check()
    stats = {}
    for name,count in (("prefix",cut),("full",n)):
        async with AsyncExitStack() as s:
            other = Ledger(book.data)
            client = await subscriber(config,name,s)
            t = clock()
            await read(client,other,count,batch,partial=count<n)
            stats[name+"_replay_s"] = count/(max(other.committed.values())-t)
            if other.ordering or other.duplicates or len(other.committed)!=count:
                raise ValueError("invalid replay")
            verify_prefix(other)
            if count==n:
                other.check()
    return stats | {"checkpoint_count":cut, "replay_ok":True}


async def fault(config, job, book, producers):
    case = job.case
    batch = config["batch"]
    stats = {}
    allowed = set()
    if case in ("before_ack","after_ack","producer_crash","reclaim"):
        child = await asyncio.create_subprocess_exec(sys.executable,"-m","phase5.crash",
            json.dumps(config),case,stdout=asyncio.subprocess.PIPE)
        try:
            output,_ = await asyncio.wait_for(child.communicate(),90)
        finally:
            if child.returncode is None:
                child.kill()
                await child.wait()
        if child.returncode!=71:
            raise RuntimeError("fault not injected")
        info = json.loads(output.splitlines()[-1])
        t = info["time"]
        if case=="producer_crash":
            allowed.add(10)
            await send(producers,book,[clock()]*(book.n-10),batch,10)
            stats.update(confirmed_before_crash=10,uncertain_id=10,boundary=info["boundary"])
        else:
            ids = info["ids"]
            if case=="after_ack":
                book.committed.update(dict.fromkeys(ids,t))
                book.received.update(dict.fromkeys(ids,t))
                book.last.update({book.data.items[i][1]:i for i in ids})
            else:
                stats["unacked_before_crash"] = ids
                if not ids or len(set(ids))!=len(ids):
                    raise ValueError("invalid crash witness")
    else:
        if case=="backlog_restart":
            async with AsyncExitStack() as s:
                c = await subscriber(config,"fault",s)
                await read(c,book,book.n//4,batch,partial=True)
        t = clock()
        stats["restart_s"] = await asyncio.to_thread(restart_broker)
    async with AsyncExitStack() as s:
        c = await subscriber(config,"fault",s)
        await read(c,book,book.n-len(book.committed),batch)
        book.check(allowed)
        stats["recovery_s"] = max(book.committed.values())-t
        pending = stats.get("unacked_before_crash",[])
        if not set(pending).issubset(book.committed):
            raise ValueError("missing reclaimed ID")
        stats["recovered_pending"] = len(pending)
        stats["duplicate_deliveries_including_reclaim"] = len(pending)+book.duplicates
    async with AsyncExitStack() as s:
        oracle = Ledger(book.data)
        c = await subscriber(config,"audit",s)
        start = clock()
        await read(c,oracle,book.n,batch)
        oracle.check(allowed)
        stats.update(replay_ok=True,full_replay_s=book.n/(max(oracle.committed.values())-start))
    return stats


async def execute(config, job, book):
    family,case = job.family,job.case
    pub = family in ("Q1","Q3","Q4")
    consume = family in ("Q2","Q3","Q4") or case=="scale"
    batch = 1 if case=="single" else config["batch"]
    admin = adapter(config)
    details = {}
    before = storage_bytes()
    init = clock()
    async with AsyncExitStack() as stack:
        stack.push_async_callback(admin.close)
        await admin.create()
        stack.push_async_callback(drop,config)
        writers = [adapter(config) for _ in range(job.writers)]
        for c in writers:
            stack.push_async_callback(c.close)
        details["init_s"] = clock()-init
        if family=="Q0":
            details.update(await controls(config,book.data))
        if pub:
            # Open connections before the measured interval where the API allows it.
            t = clock()
            for writer in writers:
                if hasattr(writer,"connect_writer"):
                    await writer.connect_writer()
            details["publisher_setup_s"] = clock()-t
        if not pub and case!="producer_crash":
            t = clock()
            await send(writers,book,[t]*book.n,config["batch"])
            details["prefill_s"] = clock()-t
        groups = [list(range(i,config["partitions"],job.readers)) for i in range(job.readers)]
        counts = [sum(p in group for p,_ in book.data.routing) for group in groups]
        clients = []
        setup = clock()
        if consume:
            for group in groups:
                clients.append(await subscriber(config,"main",stack,group))
            details["subscriber_setup_s"] = clock()-setup
        schedule = offsets(case,book.data)
        mon = Monitor()
        try:
            start = clock()
            if family=="Q6":
                details.update(await fault(config,job,book,writers))
            elif family=="Q0" or case=="replay":
                details.update(await replay(config,book,batch))
            else:
                async with asyncio.TaskGroup() as tg:
                    for c,count in zip(clients,counts):
                        tg.create_task(read(c,book,count,batch,start if family=="Q4" else None))
                    if case=="saturation":
                        rate = 1000
                        cursor = start
                        details["stages"] = []
                        for i in range(0,book.n,10000):
                            await send(writers,book,[cursor+j/rate for j in range(10000)],batch,i)
                            cursor += 10000/rate
                            await asyncio.sleep(max(0,cursor-clock()))
                            lag = len(book.due)-len(book.committed)
                            details["stages"].append(dict(rate=rate,lag=lag,overrun_s=clock()-cursor))
                            rate = rate*2 if lag<500 and clock()-cursor<.1 else max(500,rate//2)
                            cursor = clock()
                    elif pub:
                        tg.create_task(send(writers,book,[start+x for x in schedule],batch))
            end = clock()
        finally:
            resources = mon.finish()
            book.resources = resources
        after = storage_bytes()
        details.update(storage_bytes=after,storage_growth_bytes=after-before)
        if family=="Q1":
            c = await subscriber(config,"verify",stack)
            await read(c,book,book.n,config["batch"])
        if family!="Q6":
            book.check()
        if consume:
            details.update(per_reader=counts,jain_fairness=book.n**2/(len(counts)*sum(x*x for x in counts)))
        if pub or consume:
            finish = max([start]+([max(book.confirmed.values())] if pub else [])+
                         ([max(book.committed.values())] if consume else []))
            details.update(book.metrics(start,finish,pub,consume))
            if family=="Q4":
                at = lambda t: sum(x<=start+t for x in book.due.values())-sum(
                    x<=start+t for x in book.committed.values())
                details["backlog_growth_s"] = (at(20)-at(10))/10
                details["burst_drain_s"] = max(0,max(book.committed[i] for i in range(1100))-start-20)
        if resources["cpu_seconds"] is not None:
            details["cpu_per_1k"] = resources["cpu_seconds"]*1000/book.n
        if resources["swap_peak_bytes"] or resources["oom_events"]:
            raise RuntimeError("resource budget violated")
        return book.status() | {"seconds":end-start} | details


async def drop(config):
    # After a broker fault the original control connection may be stale.
    control = adapter(config)
    try:
        await control.delete()
    finally:
        await control.close()


async def controls(config, data):
    """Small same-key probes in an independent namespace, never timed."""
    from uuid import uuid4
    details = {}
    def separate(n):
        return dict(config,name="p5-"+uuid4().hex,partitions=n)
    async with AsyncExitStack() as stack:
        if config["broker"] in ("kafka","redpanda"):
            from .compat import compatibility
            other = separate(1)
            admin = adapter(other)
            stack.push_async_callback(admin.close)
            await admin.create()
            stack.push_async_callback(drop,other)
            details["a2_api"] = await compatibility(other,data.items[0])
        for n in sorted({config["partitions"],8}):
            probe = separate(n)
            writer = adapter(probe)
            stack.push_async_callback(writer.close)
            await writer.create()
            stack.push_async_callback(drop,probe)
            rows = [(k,v[8:],0) for _,k,v in data.items[:16]]*2
            oracle = Ledger(Dataset(rows,len(rows),n))
            await send([writer],oracle,[clock()]*len(rows),config["batch"])
            if config["broker"]=="redis" and n==8 and len(data.items)>=10000:
                details["redis_pressure"] = await redis_limit(writer,oracle.data.items[0])
            reader = await subscriber(probe,"control",stack)
            await read(reader,oracle,len(rows),config["batch"])
            oracle.check()
    return details | {"intentional_repeats_per_probe":16}


async def redis_limit(writer,item):
    """Fail closed at a temporary low ceiling instead of filling host memory."""
    from redis.exceptions import OutOfMemoryError
    client = writer.connection()
    info = await client.info("memory")
    if info["maxmemory"]<=0:
        raise RuntimeError("missing Redis ceiling")
    try:
        await client.config_set("maxmemory",max(1,info["used_memory"]//2))
        try:
            await writer.publish([item])
        except OutOfMemoryError:
            return {"explicit_rejection":True,"prior_backlog":32}
        raise ValueError("Expected explicit noeviction rejection")
    finally:
        await client.config_set("maxmemory",info["maxmemory"])
