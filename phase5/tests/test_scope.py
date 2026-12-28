import json
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
import unittest

from phase5.scope import HERE, scope, signature
from phase5.reuse import carry, ready
from phase5.plans import tuning, suite


class ScopeTests(unittest.TestCase):
    def test_broker_and_shared_inputs(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            for f in [*HERE.glob("*.py"),*HERE.glob("adapters/*.py"),HERE/"Dockerfile",
                      HERE/"requirements.txt",HERE/"docker-compose.yml"]:
                out = root/f.relative_to(HERE)
                out.parent.mkdir(exist_ok=True)
                shutil.copyfile(f,out)
            def snapshot():
                return {b:scope(b,root) for b in ("kafka","redpanda","rabbitmq","redis")}
            def changes(path,old,new):
                before = snapshot()
                text = path.read_text(encoding="utf8")
                path.write_text(text.replace(old,new),encoding="utf8")
                return {b for b,h in snapshot().items() if before[b]!=h}
            self.assertEqual(changes(root/"docker-compose.yml","rabbitmq:4.1","rabbitmq:test"),{"rabbitmq"})
            self.assertEqual(changes(root/"adapters/kafka.py","import ","# import "),{"kafka","redpanda"})
            self.assertEqual(changes(root/"workloads.py","import ","# import "),set(snapshot()))
            self.assertEqual(changes(root/"docker-compose.yml","memswap_limit","other_limit"),set(snapshot()))

    def test_copy_verified_and_skip_changed(self):
        with TemporaryDirectory() as tmp:
            src = Path(tmp)/"a"
            dst = Path(tmp)/"b"
            hardware = dict.fromkeys(("host","host_cpu","host_ram","engine_cpu","engine_ram","cgroup"),1)
            dep = dict(image_id="broker",client_image_id="client")
            for broker in ("kafka","rabbitmq"):
                folder = src/(broker+"-durable")
                (folder/"correctness").mkdir(parents=True)
                cfg = tuning(broker,"durable",4)
                code = scope(broker) if broker=="kafka" else "changed"
                sig = signature(hardware,code,{}, {},dep,"durable")
                lock = dict(signature=sig,config=cfg,deployment=dep)
                (folder/"lock.json").write_text(json.dumps(lock))
                for job in suite("correctness",cfg):
                    row = dict(**lock,scope=code,hardware=hardware,client_versions={},datasets={},
                               job=job.data(),passed=True)
                    (folder/"correctness"/(job.size+".json")).write_text(json.dumps(row))
            carry(src,dst)
            self.assertTrue(ready(dst/"kafka-durable"))
            self.assertFalse((dst/"rabbitmq-durable").exists())
            self.assertTrue((src/"rabbitmq-durable").exists())
            with self.assertRaises(ValueError):
                carry(src,dst)
            path = dst/"kafka-durable/correctness/S.json"
            row = json.loads(path.read_bytes())
            row["passed"] = False
            path.write_text(json.dumps(row))
            with self.assertRaises(ValueError):
                ready(dst/"kafka-durable")
            self.assertTrue(ready(src/"kafka-durable"))
