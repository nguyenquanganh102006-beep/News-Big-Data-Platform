from pathlib import Path
import sys
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"benchmark/roles"))
from w6_report import visibility


class VisibilityTest(unittest.TestCase):
    def setUp(self):
        rows = []
        for i,phase in enumerate(("first","warm","overlap","after","rollback")):
            for client in range(5):
                new = phase=="after"
                rows.append(dict(client=client,phase=phase,generation=int(new),sha256=("b" if new else "a"),
                                 start=i*10,end=i*10+4+client,seconds={str(k):.1 for k in range(14)}))
        self.group = dict(samples=rows,clients=5,expected_sha256=["a","b"],
                          changes=[dict(start=21,end=22,generation=1),dict(start=38,end=39,generation=0)])

    def test_all_clients_not_just_first(self):
        result = visibility(self.group)
        self.assertEqual(result["publish_first_completion_s"],12)
        self.assertEqual(result["publish_all_completed_s"],16)
        self.assertEqual(result["last_old_completion_s"],6)
        self.assertEqual(result["rollback_all_completed_s"],9)

    def test_stale_after_publish(self):
        self.group["samples"][15].update(generation=0,sha256="a")
        with self.assertRaisesRegex(ValueError,"version"):
            visibility(self.group)

    def test_query_longer_than_pack(self):
        self.group["samples"][3]["seconds"]["1"]=12
        with self.assertRaisesRegex(ValueError,"timeline"):
            visibility(self.group)

    def test_missing_overlap(self):
        self.group["changes"][0]["end"]=25
        with self.assertRaisesRegex(ValueError,"Publication"):
            visibility(self.group)

    def test_duplicate_client(self):
        self.group["samples"][-1]["client"]=0
        with self.assertRaisesRegex(ValueError,"client"):
            visibility(self.group)
