import sys
from pathlib import Path
from unittest import TestCase

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"benchmark/roles"))
from pressure_timeout import FILES, validate_failure, validate_backlog


class PressureTimeout(TestCase):
    def test_only_exact_legacy_timeout(self):
        hashes = {key:"hash" for key in FILES}
        row = dict(status="failed", candidate="redis1", series=True, processor="polars",
                   profile="P4-live", purpose="broker", repetition=1, rate=50,
                   input_rows=10000, workload="W1-10000-s20261201-frozen-v1",
                   batch_limit=1, core_sha256="core", business_source_unchanged=True,
                   production_pointer_unchanged=True, ranking_eligible=False,
                   error="TimeoutError('Broker trial exceeded one hour')",
                   topic="role-p4-"+"1"*32, trial_id="P4-redis1-live-"+"1"*12,
                   harness_sha256=hashes)
        validate_failure(row,"core",hashes)
        for key,value in dict(status="passed",candidate="redis512",rate=5,
                              error="OutOfMemoryError",production_pointer_unchanged=False,
                              trial_id="other",batch_limit=512,ranking_eligible=True).items():
            with self.subTest(key=key), self.assertRaises(ValueError):
                validate_failure(dict(row,**{key:value}),"core",hashes)

    def test_all_deliveries_accounted_for(self):
        counts = dict(end=10000,pending=0,ack=900,ready=9100)
        validate_backlog(counts)
        for bad in (dict(end=9999),dict(ready=0),dict(pending=1),dict(ack=10000,ready=0)):
            with self.assertRaises(ValueError):
                validate_backlog(dict(counts,**bad))
