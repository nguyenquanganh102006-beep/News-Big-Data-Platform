import unittest
from unittest.mock import Mock, patch
from scripts.phase1_fault import ORDER, placement, removal, fetch, attempt
import requests


class FaultTests(unittest.TestCase):
    def test_distinct_live_replicas(self):
        snap={"blocks":{"x":{"locations":["a","a","dead"]},"y":{"locations":["dead"]}}}
        self.assertEqual(placement(snap,{"a","b"},2),dict(
            block_count=2,unavailable=1,under_replicated=2,replicas=1))
        self.assertEqual([ORDER.count(i) for i in (1,2,3)], [2,2,2])
        self.assertTrue(all(a!=b for a,b in zip(ORDER, ORDER[1:])))

    def test_matching_nn_log_only(self):
        nn=Mock()
        nn.logs.return_value=b"2026-12-27T06:00:00.142356109Z removeDeadDatanode: lost heartbeat from 10.0.0.2:9866, removeBlocksFromBlockMap true"
        self.assertIsNone(removal(nn,0,"10.0.0.1:9866"))
        result=removal(nn,0,"10.0.0.2:9866")
        self.assertIsNone(removal(nn,result["epoch"]+1,"10.0.0.2:9866"))

    @patch("scripts.phase1_fault.time.sleep")
    @patch("scripts.phase1_fault.attempt")
    def test_retry_preserves_failures(self, read, sleep):
        failed=({"ok":False,"target":"dead:9866"},None)
        read.side_effect=[failed,({"ok":True,"target":"live:9866"},b"abc")]
        logs,data=fetch("/root","file",{},b"abc",2)
        self.assertEqual(read.call_args.args[3],{"dead:9866"})
        self.assertEqual(len(logs),2)
        self.assertEqual(data,b"abc")
        read.side_effect=[failed]
        self.assertEqual(fetch("/root","file",{},b"abc",0),([failed[0]],None))

    @patch("scripts.phase1_fault.requests.Session")
    def test_timeout_recorded(self, session):
        session.return_value.__enter__.return_value.get.side_effect=requests.Timeout("expired")
        log,data=attempt("/root","file",{},set(),b"x",False)
        self.assertIsNone(data)
        self.assertFalse(log["ok"])
        self.assertEqual(log["error"],"Timeout")
