import json
from pathlib import Path
import sys
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'benchmark/roles'))
from artifact_io import export_evidence,hydrate_evidence,sha256
from evict_journal_copies import evict_trial,require_idle
from verified_cache_inventory import inspect_trial,eligible


class EvictJournal(unittest.TestCase):
    def test_read_only_inventory(self):
        with tempfile.TemporaryDirectory() as directory:
            exp,trial,archive=self.fixture(Path(directory))
            report=inspect_trial(exp,trial,"core")
            self.assertEqual({x["file"] for x in report["copies"]},{"journal.duckdb","canonical.duckdb"})
            self.assertTrue(eligible("ui/dashboard_snapshots/a2_001/gold/streaming/provisional.duckdb"))
            self.assertFalse(eligible("ui/dashboard_snapshots/../gold/streaming/provisional.duckdb"))
            self.assertFalse(eligible("silver/catalog.parquet"))
            original=sha256(archive)
            path=trial/"canonical.duckdb"
            path.write_bytes(b"x"*path.stat().st_size)
            with self.assertRaisesRegex(ValueError,"differs"):
                inspect_trial(exp,trial,"core")
            self.assertTrue(path.exists())
            self.assertTrue((trial/"artifact_hydrated.json").exists())
            self.assertEqual(original,sha256(archive))

    def fixture(self,root):
        source=root/'source'/'trial';source.mkdir(parents=True)
        result={'status':'passed','trial_id':'trial','core_sha256':'core','business_source_unchanged':True,'production_pointer_unchanged':True}
        (source/'result.json').write_text(json.dumps(result))
        (source/'journal.duckdb').write_bytes(b'journal\x00'*32)
        (source/'canonical.duckdb').write_bytes(b'gold must remain')
        experiment=root/'experiment';trial=experiment/'runs'/'trial'
        metadata=export_evidence(source,trial);hydrate_evidence(trial)
        checks=[]
        for name in ('reference','serving','ui','gold'):
            report=trial/(name+'.json');report.write_text(json.dumps({'passed':True}))
            checks.append({'name':name,'report':report.name,'sha256':sha256(report)})
        (trial/'worker_validation.json').write_text(json.dumps({'passed':True,'checks':checks,'scratch_release':{'complete':True,'archive_sha256':metadata['sha256']}}))
        return experiment,trial,experiment/metadata['archive_relative_to_experiment']

    def test_only_duplicate_removed_and_full_hydration_restores_identical_bytes(self):
        with tempfile.TemporaryDirectory() as directory:
            experiment,trial,archive=self.fixture(Path(directory))
            before=sha256(archive);journal=(trial/'journal.duckdb').read_bytes()
            report=evict_trial(experiment,trial,'core')
            self.assertEqual(report['status'],'evicted_restorable_copy')
            self.assertFalse((trial/'journal.duckdb').exists())
            self.assertFalse((trial/'artifact_hydrated.json').exists())
            self.assertEqual(sha256(archive),before)
            self.assertEqual((trial/'canonical.duckdb').read_bytes(),b'gold must remain')
            hydrate_evidence(trial)
            self.assertEqual((trial/'journal.duckdb').read_bytes(),journal)
            self.assertTrue((trial/'artifact_hydrated.json').exists())

    def test_changed_archive_or_unmatched_copy_is_never_removed(self):
        for changed in ('archive','journal'):
            with self.subTest(changed=changed),tempfile.TemporaryDirectory() as directory:
                experiment,trial,archive=self.fixture(Path(directory))
                path=archive if changed=='archive' else trial/'journal.duckdb'
                if changed=='archive':
                    with path.open('ab') as stream:stream.write(b'changed')
                else:path.write_bytes(b'x'*path.stat().st_size)
                with self.assertRaises(AssertionError):evict_trial(experiment,trial,'core')
                self.assertTrue((trial/'journal.duckdb').exists())
                self.assertTrue((trial/'artifact_hydrated.json').exists())

    def test_outside_trial_path_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            with self.assertRaises(AssertionError):evict_trial(root/'experiment',root/'data/bronze','core')

    def test_live_deferred_continuation_blocks_maintenance_even_without_worker(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            (root/'pending.json').write_text(json.dumps({'pid':123,'pid_creation':1}))
            owner=SimpleNamespace(pid=123,create_time=lambda:1,cmdline=lambda:['python','benchmark/roles/after_queue.py'])
            process=lambda pid=None:SimpleNamespace(parents=lambda:[]) if pid is None else owner
            with patch('evict_journal_copies.psutil.Process',side_effect=process),patch('evict_journal_copies.subprocess.check_output') as docker:
                with self.assertRaises(RuntimeError):require_idle(root)
                docker.assert_not_called()


if __name__=='__main__':unittest.main()
