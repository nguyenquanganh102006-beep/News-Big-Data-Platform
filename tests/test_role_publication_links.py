from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
import os

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'benchmark/roles'))
from link_publication_copies import link_copy


class PublicationLinks(unittest.TestCase):
    def fixture(self,root):
        trial=root/'trial';trial.mkdir()
        source=trial/'canonical.duckdb';source.write_bytes(b'preserved gold')
        duplicate=trial/'ui/dashboard_snapshots/private/gold/batch/canonical.duckdb'
        duplicate.parent.mkdir(parents=True);duplicate.write_bytes(source.read_bytes())
        return trial,source,duplicate

    def test_same_bytes_retain_both_paths_and_share_physical_file(self):
        with tempfile.TemporaryDirectory() as directory:
            trial,source,duplicate=self.fixture(Path(directory))
            with patch('link_publication_copies.allocated_bytes',return_value=4096):report=link_copy(trial,source,duplicate)
            self.assertEqual(report['status'],'shared_bytes_unchanged')
            self.assertTrue(os.path.samefile(source,duplicate))
            self.assertEqual(source.read_bytes(),b'preserved gold')
            self.assertEqual(duplicate.read_bytes(),b'preserved gold')
            self.assertEqual(link_copy(trial,source,duplicate)['status'],'already_shared')

    def test_failed_link_restores_original_duplicate(self):
        with tempfile.TemporaryDirectory() as directory:
            trial,source,duplicate=self.fixture(Path(directory))
            with patch('link_publication_copies.allocated_bytes',return_value=4096),patch('link_publication_copies.os.link',side_effect=OSError('injected link failure')):
                with self.assertRaises(OSError):link_copy(trial,source,duplicate)
            self.assertEqual(source.read_bytes(),b'preserved gold')
            self.assertEqual(duplicate.read_bytes(),b'preserved gold')
            self.assertFalse(os.path.samefile(source,duplicate))

    def test_different_payload_or_outside_path_is_never_replaced(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);trial,source,duplicate=self.fixture(root)
            duplicate.write_bytes(b'different gold')
            self.assertEqual(link_copy(trial,source,duplicate)['status'],'different_bytes_skipped')
            self.assertEqual(duplicate.read_bytes(),b'different gold')
            with self.assertRaises((ValueError,AssertionError)):link_copy(trial,source,root/'outside.duckdb')


if __name__=='__main__':unittest.main()
