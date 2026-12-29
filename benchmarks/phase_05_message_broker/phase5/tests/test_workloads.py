"""Transport-free unit tests. The in-memory log is never a benchmark target."""
import asyncio
from collections import defaultdict
from itertools import count
import unittest
from unittest.mock import patch

from phase5 import workloads
from phase5.delivery import Dataset, Ledger
from phase5.plans import Job


def sample(n=40, partitions=8):
    return Dataset(((f"k{i%12}".encode(), b'{"version":%d}' % i, i*.5+100)
                    for i in range(n)), n, partitions)


def row(data, i):
    return (*data.items[i], i)


class LedgerTests(unittest.TestCase):
    def test_wrong_payload_shard_key_and_id(self):
        data = sample()
        p, key, wire = data.items[0]
        for bad in [(p,key,wire+b" ",0),(p+1,key,wire,0),(p,b"wrong",wire,0),
                    (p,key,b"",0),(p,key,b"x"*9,0)]:
            with self.subTest(bad=bad):
                ledger = Ledger(data)
                with self.assertRaises(ValueError):
                    ledger.receive([bad], 1.)
                self.assertEqual(ledger.status()["corrupt"], 1)
                self.assertFalse(ledger.received)

    def test_missing_duplicate_and_order(self):
        data = sample(13)
        ledger = Ledger(data)
        ledger.receive([row(data,i) for i in range(1,13)], 1.)
        ledger.committed.update(ledger.received)
        self.assertEqual(ledger.status()["missing_sample"], [0])
        with self.assertRaises(ValueError):
            ledger.check()
        # 0 and 12 concern the same key. A different key can arrive earlier.
        self.assertEqual(ledger.ordering, 0)
        ledger.receive([row(data,0)], 2.)
        ledger.committed[0] = 3.
        self.assertEqual(ledger.ordering, 1)
        with self.assertRaises(ValueError):
            ledger.check()
        ledger = Ledger(data)
        ledger.receive([row(data,i) for i in range(13)], 1.)
        ledger.committed.update(ledger.received)
        ledger.receive([row(data,0)], 3.)
        self.assertEqual(ledger.status()["duplicate_sample"], [0])
        self.assertEqual(ledger.received[0], 1.)
        with self.assertRaises(ValueError):
            ledger.check()
        ledger.check(allowed={0})

    def test_pressure_schedule_without_sleep(self):
        data = sample(1200)
        t = workloads.offsets("pressure",data)
        for index,target in [(0,0),(99,9.9),(100,10),(1099,19.99),(1100,20),(1199,29.9)]:
            self.assertAlmostEqual(t[index],target)
        for left,right,rate in [(0,100,10),(100,1100,100),(1100,1199,10)]:
            for i in range(left,right):
                self.assertAlmostEqual(t[i+1]-t[i],1/rate)
        self.assertEqual(workloads.offsets("trace",data)[:3],[0,.5,1.])


class Log:
    def __init__(self):
        self.shards = defaultdict(list)
        self.offsets = defaultdict(int)
        self.connections = []
        self.published = []
        self.deleted = False

    def open(self,config):
        client = Connection(self)
        self.connections.append(client)
        return client


class Connection:
    closed = False

    def __init__(self,log):
        self.log = log

    async def create(self):
        assert not self.log.shards

    async def delete(self):
        self.log.deleted = True

    async def publish(self,items):
        self.log.published.append(len(items))
        for shard,key,wire in items:
            entries = self.log.shards[shard]
            entries.append((shard,key,wire,len(entries)))
        await asyncio.sleep(0)
        return [workloads.clock()]*len(items)

    async def subscribe(self,shards,group):
        assert shards
        self.group = group
        self.cursors = {s:self.log.offsets[group,s] for s in shards}
        self.initial = dict(self.cursors)

    async def consume(self,limit,timeout):
        await asyncio.sleep(0)
        result = []
        for shard,offset in self.cursors.items():
            rows = self.log.shards[shard][offset:offset+limit-len(result)]
            result.extend(rows)
            self.cursors[shard] += len(rows)
        return result

    async def acknowledge(self,rows):
        for shard,_,_,pos in rows:
            assert self.log.offsets[self.group,shard]==pos
            self.log.offsets[self.group,shard] = pos+1

    async def close(self):
        self.closed = True


@unittest.skipUnless(hasattr(asyncio,"TaskGroup"),"Run these with Python 3.11 as in the client image")
class ExecutionTests(unittest.IsolatedAsyncioTestCase):
    async def exercise(self,family,case,readers=1,writers=1):
        logs = defaultdict(Log)
        log = logs["unit"]
        data = sample()
        ledger = Ledger(data)
        cfg = dict(name="unit",partitions=8,batch=7,broker="rabbitmq")
        job = Job(family,case,"unit",len(data.items),1,readers,writers)
        ticks = count(1)
        with patch.object(workloads,"adapter",lambda cfg:logs[cfg["name"]].open(cfg)), \
             patch.object(workloads,"storage_bytes",side_effect=[10,30]), \
             patch.object(workloads,"clock",lambda:next(ticks)*.001), \
             patch.object(workloads,"Monitor") as monitor:
            monitor.return_value.finish.return_value = dict(cpu_seconds=None,swap_peak_bytes=0,oom_events=0)
            results = await asyncio.wait_for(workloads.execute(cfg,job,ledger),2)
            monitor.return_value.finish.assert_called_once()
        if family=="Q0":
            self.assertEqual(results["intentional_repeats_per_probe"],16)
            self.assertEqual(len(logs),2)
        for namespace in logs.values():
            self.assertTrue(namespace.deleted)
            self.assertTrue(all(c.closed for c in namespace.connections))
        self.assertEqual(results["storage_growth_bytes"],20)
        self.assertEqual(results["acknowledged"],ledger.n)
        self.assertEqual(results["missing"],0)
        self.assertEqual(results["duplicates"],0)
        self.assertEqual(sum(log.published),ledger.n)
        return results, log

    async def test_checkpoint_and_independent_replay(self):
        for family,case in (("Q0","equivalence"),("Q5","replay")):
            results,log = await self.exercise(family,case)
            self.assertTrue(results["replay_ok"])
            checkpoint = [sum(c.initial.values()) for c in log.connections
                          if getattr(c,"group",None)=="unit-checkpoint"]
            self.assertEqual(checkpoint,[0,10])
            self.assertEqual(results["checkpoint_count"],10)
            self.assertGreater(results["full_replay_s"],0)

    async def test_publisher_and_prefilled_consumer(self):
        for case in ("single","batch","parallel"):
            results,log = await self.exercise("Q1",case,writers=4 if case=="parallel" else 1)
            self.assertEqual(max(log.published),1 if case=="single" else 7)
            self.assertGreater(results["published_s"],0)
            self.assertNotIn("delivered_s",results)
        for case in ("single","batch"):
            results,_ = await self.exercise("Q2",case)
            self.assertGreater(results["prefill_s"],0)
            self.assertGreater(results["acked_s"],0)
            self.assertNotIn("published_s",results)

    async def test_independent_sender_receiver_and_shards(self):
        results,_ = await self.exercise("Q3","capacity",readers=2,writers=2)
        self.assertGreater(results["published_s"],0)
        self.assertGreater(results["delivered_s"],0)
        self.assertGreater(results["acked_s"],0)
        self.assertEqual(results["backlog"][-1][1],0)
        for n in (1,2,4,8):
            results,log = await self.exercise("Q5","scale",readers=n)
            actual = [sum(c.cursors.values()) for c in log.connections if hasattr(c,"cursors")]
            self.assertEqual(len(actual),n)
            self.assertEqual(results["per_reader"],actual)
            self.assertEqual(sum(actual),40)
            self.assertGreater(results["jain_fairness"],0)
            self.assertLessEqual(results["jain_fairness"],1)
