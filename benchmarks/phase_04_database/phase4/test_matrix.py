"""No Docker or database work. Verify fail-closed controls and schedule."""
from collections import Counter
import unittest
from unittest.mock import patch

from .launch import blockers,GIB
from .resource_monitor import _parse
from .workloads import matrix,batch,crash
from .model import empty,apply
from .test_contract import fixture


class Matrix(unittest.TestCase):
    def test_guard(self):
        env = dict(containers=[],phase3_active=False,phase3_verified=265,cgroup="2",engine_cpu=16,
                   host_cpu=16,cpu_percent=10,host_available=7*GIB,engine_ram=8*GIB,
                   linux={"available":6*GIB},disk_free=30*GIB,disk_bytes_per_s=0)
        for small in (False,True):
            self.assertFalse(blockers(env,small))
            self.assertTrue(blockers(dict(env,phase3_active=True),small))
            self.assertTrue(blockers(dict(env,linux={"available":2*GIB}),small))
        self.assertTrue(blockers(dict(env,phase3_verified=264),False))
        self.assertFalse(blockers(dict(env,host_available=4*GIB),True))
        self.assertTrue(blockers(dict(env,host_available=4*GIB-1),True))
        self.assertTrue(blockers(dict(env,host_available=4*GIB),True,small_mib=2048))

    def test_swap_pressure(self):
        from .launch import swap_pressure
        before = dict(swap_pages=5, swap_out=3)
        self.assertFalse(swap_pressure(dict(swap_pages=6, swap_out=3),before))
        self.assertTrue(swap_pressure(dict(swap_pages=6, swap_out=4),before))
        self.assertTrue(swap_pressure(dict(swap_pages=261, swap_out=3),before))

    def test_matrix(self):
        for size in ("S","M","L"):
            jobs = list(matrix("official",size))
            self.assertEqual(jobs[0],("D0","equivalence",1))
            self.assertEqual(jobs,list(matrix("resume",size)))
            self.assertEqual(len(jobs),len(set(jobs)))
            self.assertIn(("D2","4",1),jobs)
            self.assertIn(("D2","72",1),jobs)
            if size=="M":
                self.assertEqual(Counter(k for k,_,_ in jobs)["D4"],6)
                self.assertEqual(Counter(k for k,_,_ in jobs)["D6"],3)

    def test_transaction_trace(self):
        state = fixture()
        remove = empty()
        remove["articles"]["r"] = None
        together = empty()
        apply(together,batch([state,remove]))
        apply(state,remove)
        self.assertEqual(state,together)

    def test_fault_point(self):
        with patch("phase4.workloads.open_adapter") as connect,patch("phase4.workloads.os._exit") as stop:
            crash("postgres","p4_test",{},"after")
            connect.return_value.write.assert_called_with({},interrupt=False)
            stop.assert_called_with(72)

    def test_cgroup_units(self):
        point = _parse({"cpu.max":"400000 100000","cpu.stat":"usage_usec 1500000\nthrottled_usec 3",
                        "memory.events":"oom 0","memory.current":"450","memory.swap.max":"0",
                        "memory.swap.current":"0","memory.max":"1000","io.stat":"8:0 rbytes=12 wbytes=7"})
        self.assertEqual(point["cores"],4)
        self.assertEqual(point["cpu"],1.5)
        self.assertEqual(point["read"],12)
        self.assertEqual(point["write"],7)
