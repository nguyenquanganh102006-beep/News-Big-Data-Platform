import unittest
from contextlib import ExitStack
from unittest.mock import patch
from types import SimpleNamespace

from phase6 import guard
from phase6.benchmark import launch


class GuardTests(unittest.TestCase):
    def setUp(self):
        ctx=ExitStack()
        self.addCleanup(ctx.close)
        ctx.enter_context(patch.object(guard.Path,"exists",return_value=True))
        self.stage=ctx.enter_context(patch.object(guard.Path,"read_text",return_value="# Phase 5\n\nCompleted"))
        ctx.enter_context(patch.object(guard,"_disk",return_value=0))
        ctx.enter_context(patch.object(guard.time,"monotonic",side_effect=range(100)))
        ctx.enter_context(patch.object(guard.psutil,"cpu_count",return_value=16))
        ctx.enter_context(patch.object(guard.psutil,"cpu_percent",return_value=5))
        self.memory=ctx.enter_context(patch.object(guard.psutil,"virtual_memory"))
        self.memory.return_value.available=5*guard.GIB
        self.disk=SimpleNamespace(free=30*guard.GIB,total=100*guard.GIB)
        ctx.enter_context(patch.object(guard.shutil,"disk_usage",return_value=self.disk))
        ctx.enter_context(patch.object(guard.psutil,"process_iter",return_value=[]))
        self.proc=ctx.enter_context(patch.object(guard.psutil,"Process")).return_value
        self.proc.memory_info.return_value.rss=1.32*guard.GIB

    def test_benchmark_skips_only_host_ram_threshold(self):
        self.memory.return_value.available=3*guard.GIB
        self.proc.memory_info.return_value.rss=guard.GIB//8
        guard.check(benchmark=True)
        launch.guard("official")
        with self.assertRaisesRegex(SystemExit,"RAM free"):
            guard.check()
        with patch.object(guard.psutil,"cpu_percent",return_value=95):
            with self.assertRaisesRegex(SystemExit,"CPU free"):
                launch.guard("official")
        with patch.object(guard,"_disk",side_effect=[0,50*2**20]):
            with self.assertRaisesRegex(SystemExit,"disk .*MiB/s"):
                launch.guard("official")
        self.disk.free=15*guard.GIB
        with self.assertRaisesRegex(SystemExit,"disk free"):
            launch.guard("official")

    def test_only_large_builder_after_broker(self):
        with self.assertRaisesRegex(SystemExit,"RSS"):
            guard.check()
        guard.check(large_dataset=True)
        self.stage.return_value="# Phase 5\n\nmeasure"
        with self.assertRaisesRegex(SystemExit,"RSS"):
            guard.check(large_dataset=True)

    def test_builder_keeps_limits(self):
        self.memory.return_value.available=3*guard.GIB
        with self.assertRaisesRegex(SystemExit,"RAM free"):
            guard.check(large_dataset=True)
        self.memory.return_value.available=5*guard.GIB
        self.proc.memory_info.return_value.rss=2.1*guard.GIB
        with self.assertRaisesRegex(SystemExit,"RSS"):
            guard.check(large_dataset=True)
