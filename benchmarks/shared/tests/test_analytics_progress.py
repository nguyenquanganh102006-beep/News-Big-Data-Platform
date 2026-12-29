import json
from pathlib import Path
from shutil import copyfile
from tempfile import TemporaryDirectory
from unittest import TestCase

from scripts.analytics_progress import phase6_progress


class AnalyticsProgress(TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        matrix = Path("phase6/reports/matrix_v3.csv")
        (self.root/matrix.parent).mkdir(parents=True)
        copyfile(matrix,self.root/matrix)
        self.chain = self.root/"data_artifacts/phase6_chain"
        self.chain.mkdir(parents=True)
        self.folder = self.root/"data_artifacts/phase6/bench/demo"
        self.folder.mkdir(parents=True)

    def marker(self, stage, detail="demo-123-check-M.log"):
        (self.chain/"progress.md").write_text(f"# Phase 6 · demo\n\n{stage}\n\n{detail}\n\nPID 123",encoding="utf8")

    def test_absent_and_wait(self):
        self.assertEqual(phase6_progress(self.root)[0],"Chưa chạy")
        self.marker("WAITING_FOR_EXECUTION","Phase 5 · msg5 · measure")
        status, summary, report = phase6_progress(self.root)
        self.assertEqual(status,"Chờ Phase 5")
        self.assertIn("B0 0/4 · pilot 0/12 · chính thức 0/120",summary)
        self.assertIn("B7 · Nạp lại",report)
        self.assertIn("| AN0 | AN1 | AN2 | AN3 |",report)
        self.assertNotIn("AN4",report)

    def test_stop_after_official_checkpoint(self):
        key="official-AN0-00-1"
        (self.folder/key).mkdir()
        (self.folder/key/"passed.json").write_text(json.dumps(dict(status="PASS",correctness=True,run_key=key)))
        (self.folder/"progress.json").write_text(json.dumps(dict(key=key,state="BENCHMARK_RUNNING")))
        self.marker("STOPPED","checkpoint")
        status,summary,report=phase6_progress(self.root)
        self.assertEqual(status,"Đã dừng")
        self.assertIn("1/120",summary)
        self.assertIn("Đã đạt",report)

    def test_data_and_failure(self):
        self.marker("FAILED")
        (self.chain/"demo-123-check-M.log").write_text(
            "Phase5 Completed, CPU 1%, RSS 1.30GiB\nValueError: fixture")
        for name in ("data_artifacts/phase6/datasets/v3/e2e/M/manifest.json",
                     "phase6/datasets/manifests/v3/e2e/M.json"):
            p=self.root/name
            p.parent.mkdir(parents=True)
            p.write_text(json.dumps({"rows":{"events":5000,"articles":10788,"catalog":795808}}))
        status,_,report=phase6_progress(self.root)
        self.assertEqual(status,"Lỗi")
        self.assertIn("RSS 1.30GiB",report)
        self.assertIn("ValueError",report)
        self.assertIn("| M | 5.000 | 10.788 | 795.808 | Đã tạo, chờ kiểm tra |",report)

    def test_only_valid_checkpoints_and_forecast_after_pilot(self):
        self.marker("WAITING_FOR_APPROVAL")
        (self.folder/"forecast-v3.json").write_text('{"official_hours":3.5}')
        for eng in range(4):
            for stage,i in [("correctness",0), ("pilot",0), ("pilot",1), ("pilot",2)]:
                key=f"{stage}-AN{eng}-{i:02}-1"
                p=self.folder/key
                p.mkdir()
                row=dict(status="PASS",run_key=key,correctness=True)
                (p/"raw.json").write_text(json.dumps(row))
                (p/"passed.json").write_text(json.dumps(row))
        (p/"error.json").write_text('{"status":"FAIL"}')
        # Excluded attempts from the original five-engine session stay on disk.
        old=self.folder/"pilot-AN4-01-1"
        old.mkdir()
        (old/"passed.json").write_text(json.dumps(dict(status="PASS",run_key=old.name,correctness=True)))
        (old/"error.json").write_text('{"status":"FAIL"}')
        (old/"aborted.timeout").touch()
        (self.folder/"progress.json").write_text(json.dumps(dict(key=old.name,state="INTERRUPTED")))
        status,summary,report=phase6_progress(self.root)
        self.assertIn("Đã xong B0 và pilot",status)
        self.assertIn("B0 4/4 · pilot 12/12 · chính thức 0/120",summary)
        self.assertIn("16/16",report)
        self.assertIn("Lỗi và timeout đã ghi nhận **1**",report)
        self.assertNotIn("AN4",report)
        self.assertIn("3.50 giờ",report)
        self.assertIn("| AN3 · ClickHouse | 1/1 | 3/3 | 0/30 | 1 |",report)
        (p/"passed.json").write_text('{"status":"PASS","run_key":"mismatch"}')
        _,summary,report=phase6_progress(self.root)
        self.assertIn("pilot 11/12",summary)
        self.assertIn("Chờ đủ 4 lượt B0 và 12 lượt pilot",report)
