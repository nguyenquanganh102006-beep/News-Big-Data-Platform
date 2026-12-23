from pathlib import Path
import sys
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"benchmark/roles"))
from kafka_replicated import check,partition_ready,broker_partition
from replication_report import verify, CUTS


def recording(stage):
    part = dict(error_code=0,partition=0,replicas=[1,2,3],leader=1 if stage=="seed" else 2,
                isr=[2,3] if stage=="degraded" else [1,2,3])
    row = dict(stage=stage,topic="trial",raw_sha256="raw",wire_sha256="wire",partition=part)
    if stage=="seed":
        return dict(row,control={"signature":"checked"},writes=513,committed=1,end=513,messages=513)
    row.update(committed=1000,end=1000,messages=1000,journal="checked")
    if stage=="degraded":
        return dict(row,writes=487,replayed=512,inserted=487)
    return dict(row,independent_replayed=1000,second_offset=1000)


class ReplicatedKafkaTests(unittest.TestCase):
    def test_survivor_metadata_waits_for_fresh_isr(self):
        from types import SimpleNamespace
        from unittest.mock import Mock, patch
        client = Mock()
        update = client.cluster.request_update.return_value
        update.succeeded.side_effect = [False, True, True]
        def refresh(timeout_ms, future):
            self.assertIs(future,update)
            isr = [1,2,3] if client.poll.call_count==2 else [2,3]
            partition = SimpleNamespace(topic="trial",error=0,partition=0,leader=2,replicas=[1,2,3],isr=isr)
            client.cluster._partitions = {"trial":{0:partition}}
        client.poll.side_effect = refresh
        with patch("kafka_replicated.time.sleep"):
            self.assertEqual(broker_partition(client,"trial",{2,3}),recording("degraded")["partition"])
        self.assertEqual(client.poll.call_count,3)

    def test_cross_broker_evidence(self):
        control = dict(core_sha256="core",dataset_sha256="raw",fixture_unchanged=True,recovery_verified=True,
                       phases=dict(verify=dict(committed=1000,messages=1000,independent_replay=1000,
                                               signature="checked")))
        common = dict(core_sha256="core",raw_sha256="raw",input_unchanged=True,verified_messages=1000)
        kafka = dict(**common,trial_id="trial",phases={
            name:dict(recording(name),exit_code=75 if name=="seed" else 0)
            for name in ("seed","degraded","restored")})
        redis = dict(**common,trial_id="redis",phases={})
        before = [0]*4
        for i,(name,after) in enumerate(CUTS.items()):
            redis["phases"][name] = dict(topic="redis",stage=name,raw_sha256="raw",wire_sha256="wire",
                before=before,after=after,mirror=after,fsync=[1,int(i<2)],server_run_id=min(i,2),
                inserted=487,replayed=512,journal="checked",exit_code=75 if i<2 else 0)
            before = after
        self.assertEqual(verify(control,redis,kafka)["messages"],1000)
        control["phases"]["verify"]["signature"]="changed"
        with self.assertRaisesRegex(ValueError,"Journal differs"):
            verify(control,redis,kafka)

    def test_all_boundaries(self):
        seed = recording("seed")
        for stage,code in (("seed",75),("degraded",0),("restored",0)):
            r = recording(stage)
            check(r,seed,code)
            for bad in (dict(end=0),dict(committed=500),dict(messages=10),dict(wire_sha256="changed")):
                with self.assertRaises(ValueError):
                    check(dict(r,**bad),seed,code)
        with self.assertRaises(ValueError):
            check(seed,seed,0)
        with self.assertRaises(ValueError):
            check(dict(recording("restored"),second_offset=999),seed,0)
        with self.assertRaises(ValueError):
            check(dict(recording("degraded"),journal="different"),seed,0)

    def test_leader_and_sync_quorum(self):
        r = recording("degraded")
        for change in (dict(isr=[2]),dict(leader=1),dict(isr=[1,2,3]),dict(replicas=[2,3])):
            bad = dict(r["partition"],**change)
            self.assertFalse(partition_ready(bad,{2,3}))
            with self.assertRaises(ValueError):
                check(dict(r,partition=bad),recording("seed"),0)
