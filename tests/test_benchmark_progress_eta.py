from datetime import datetime
import unittest

from scripts.benchmark_progress import TZ, phase5_eta, wall_forecast
from phase5.plans import suite, tuning


class Estimate(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2026,12,28,23,58,tzinfo=TZ)
        config = tuning("kafka","baseline",4)
        self.rows = [("pilot",dict(config=config,job=j.data(),wall_s=1,
                                   metrics={"acked_s":1000}))
                     for j in suite("pilot",config)]
        self.jobs = list(suite("official",config))
        self.locks = {"kafka-baseline":dict(config=config,rough_transport_seconds=600)}

    def estimate(self,stage="measure",active=True):
        return phase5_eta(stage,active,self.now,{"kafka-baseline":self.rows},self.locks,self.now)

    def test_no_promise_when_stopped_waiting_or_stale(self):
        self.assertIn("đã dừng", self.estimate("Stopped"))
        self.assertIn("Chờ", self.estimate("Waiting"))
        self.assertIn("Chờ", self.estimate(active=False))
        self.assertIn("Đã hoàn thành", self.estimate("Completed",False))
        self.locks = {}
        self.assertIn("pilot", self.estimate())

    def test_rollover_and_progress(self):
        self.assertIn("29/12/2026", self.estimate())
        for mode,count in (("pilot",8),("smoke",1),("correctness",3)):
            self.rows.extend([(mode,dict(wall_s=1))]*count)
        for job in self.jobs[:-1]:
            self.rows.append(("official",dict(job=job.data(),wall_s=180)))
        self.assertIn("00:01 ngày 29/12/2026", self.estimate())
        self.rows.append(("official",dict(job=self.jobs[-1].data(),wall_s=180)))
        self.assertIn("xuất báo cáo",self.estimate())

    def test_forecast_uses_q0_and_matched_repeats(self):
        job = next(j for j in self.jobs if j.case=="saturation" and j.repeat==0)
        previous = [("official",dict(job=j.data(),wall_s=40)) for j in self.jobs]
        previous.append(("correctness",dict(job={"size":"L"},wall_s=30)))
        current = [("correctness",dict(job={"size":"L"},wall_s=60))]
        current.extend(("official",dict(job=j.data(),wall_s=5))
                       for j in self.jobs if j.case!="saturation")
        samples = {"previous":previous,"current":current}
        locks = dict.fromkeys(samples,self.locks["kafka-baseline"])
        self.assertEqual(wall_forecast(samples,locks,self.now),{"current":320})
        current.append(("official",dict(job=job.data(),wall_s=55)))
        self.assertEqual(wall_forecast(samples,locks,self.now),{"current":165})

    def test_in_progress_subtracts_only_elapsed_part(self):
        from datetime import timedelta
        rows=[("official",dict(job=j.data(),wall_s=30,prepare_s=5,
                               timestamp=(self.now-timedelta(seconds=35)).isoformat()))
              for j in self.jobs if j.case!="pressure" or j.repeat<2]
        samples={"kafka-baseline":rows}
        self.assertEqual(wall_forecast(samples,self.locks,self.now)["kafka-baseline"],50)
        later=self.now+timedelta(minutes=5)
        self.assertEqual(wall_forecast(samples,self.locks,later)["kafka-baseline"],30)
