"""Offline guard tests. No Docker requests or process actions."""
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from phase5 import resource_monitor as meter


class MeterTests(unittest.TestCase):
    def test_cgroup_units(self):
        point = meter._parse({"cpu.max":"200000 100000","cpu.stat":"usage_usec 250000\nthrottled_usec 5",
            "memory.max":"4096","memory.current":"1024","memory.swap.current":"0","memory.swap.max":"0",
            "memory.events":"oom 0","io.stat":"8:1 rbytes=5 wbytes=6\n8:2 rbytes=7 wbytes=8"})
        self.assertEqual((point["cores"],point["cpu"],point["read"],point["write"]),(2,.25,12,14))


    def test_partial_io_only_allowed_across_confirmed_restart(self):
        values = meter._parse({"cpu.max":"200000 100000","cpu.stat":"usage_usec 25\nthrottled_usec 0",
            "memory.max":"4096","memory.current":"1024","memory.swap.current":"0","memory.swap.max":"0",
            "memory.events":"oom 0","io.stat":"8:1 rbytes=5 wbytes=6\n8:2 wbytes=8"})
        self.assertIsNone(values["read"])
        self.assertEqual(values["write"],14)
        point = dict(values, time=1, restarts=3, rx=1, tx=2, client_cpu=1,
                     broker_memory=1024, client_memory=1024)
        for restart in (0,1):
            with patch.object(meter,"_sample",side_effect=[
                    dict(point,read=5), dict(point,time=2,restarts=3+restart)]):
                mon = meter.Monitor(interval=60)
                if restart:
                    result=mon.finish()
                    self.assertEqual(result["broker_restarts"],1)
                    self.assertIsNone(result["disk_read_bytes"])
                    self.assertIsNone(result["disk_write_bytes"])
                else:
                    with self.assertRaisesRegex(RuntimeError,"Incomplete cgroup"):
                        mon.finish()


class GuardTests(unittest.TestCase):
    def setUp(self):
        try:
            from phase5 import launch
        except ModuleNotFoundError as err:
            self.skipTest("Use project venv for host guard dependencies: "+err.name)
        self.launch = launch

    def test_total_resource_caps(self):
        for mode in ("smoke","init","pilot","official","resume"):
            for cpu in (2,4,6):
                cfg = self.launch.resources(SimpleNamespace(mode=mode,broker_cpu=cpu))
                small = mode in ("smoke","init")
                self.assertEqual(cfg["broker_cpu"]+cfg["client_cpu"],2 if small else 8)
                self.assertEqual(cfg["broker_mib"]+cfg["client_mib"],2048 if small else 5120)

    def test_broker_fenced(self):
        client = Mock()
        env = {"PHASE5_BROKER":"kafka","P5_RUN":"test"}
        c = client.containers.get.return_value
        c.name,c.id = self.launch.PROJECT+"-kafka-1","abc"
        c.labels = {"com.docker.compose.project":self.launch.PROJECT,
                    "com.docker.compose.service":"kafka","phase5.run":"test"}
        self.assertIs(self.launch._broker(client,env,"abc"),c)
        with self.assertRaises(RuntimeError):
            self.launch._broker(client,env,"wrong-id")
        for key in c.labels:
            value,c.labels[key] = c.labels[key],"other"
            with self.assertRaises(RuntimeError):
                self.launch._broker(client,env,"abc")
            c.labels[key] = value
        c.kill.assert_not_called()
