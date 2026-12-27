from collections import Counter
import json
from tempfile import TemporaryDirectory
from pathlib import Path
import unittest

from .plans import suite,config,GRIDS


class Contract(unittest.TestCase):
    def test_budget(self):
        plans = list(suite("official",19))
        counts = Counter()
        for plan in plans:
            counts[plan["benchmark_id"]] += 15 if plan["benchmark_id"]=="B0" else 10
            self.assertEqual(len(plan["indices"]),plan["count"])
        self.assertEqual([counts[f"B{i}"] for i in range(8)],[15,20,30,30,50,80,10,30])
        self.assertEqual({tuple(p["indices"]) for p in plans if p["benchmark_id"]=="B4"},{tuple(range(20))})
        self.assertEqual([(p["history"],p["count"],p["duration"]) for p in plans if p["benchmark_id"]=="B7"],
                         [(5000,n,120) for n in (120,600,1200)])
        self.assertEqual({config(e,i)["partitions"] for e in GRIDS for i in range(len(GRIDS[e]))},{1,4,8})

    def test_inbox(self):
        from .storage import Inbox
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            inbox = Inbox(root)
            def message(seq):
                return json.dumps(dict(benchmark_run_id=root.name,sequence_number=seq)).encode()
            inbox.submit([(1,0,message(1))])
            self.assertFalse(inbox.take(0,2))
            inbox.submit([(0,0,message(0)),(1,0,message(1))])
            self.assertEqual([(i.partition,i.offset) for i in inbox.take(0,2)],[(0,0),(1,0)])
            with self.assertRaises(ValueError):
                inbox.submit([(1,0,message(1)+b" ")])
            inbox.db.close()
