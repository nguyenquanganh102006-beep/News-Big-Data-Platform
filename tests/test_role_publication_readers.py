import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import pandas as pd
import polars as pl

from benchmark.roles.publication_readers import inspect_generation


class PublicationReaderTests(unittest.TestCase):
    def fixture(self, root, name, revision):
        path = root/'dashboard_snapshots'/name
        (path/'gold/batch').mkdir(parents=True)
        (path/'gold/batch/canonical.duckdb').touch()
        pl.DataFrame({'article_key': ['a']}).write_parquet(path/'articles.parquet')
        pointer = {'path': 'dashboard_snapshots/'+name, 'revision': revision,
                   'batch_revision': revision, 'articles': 1,
                   'pipeline_counts': {'gold': {'events': 1, 'articles': 1, 'pending_reviews': 0},
                                       'streaming': {'events': 0, 'articles': 0, 'pending_reviews': 0}}}
        (path/'manifest.json').write_text(json.dumps(pointer), encoding='utf-8')
        return pointer

    def data(self):
        return {'events': pd.DataFrame({'event_id': ['event']}),
                'articles': pd.DataFrame({'article_key': ['a']}),
                'links': pd.DataFrame({'article_key': ['a'], 'event_id': ['event']}),
                'reviews': pd.DataFrame(columns=['article_key'])}

    def test_request_pins_old_generation_when_current_pointer_moves(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            old = self.fixture(root, 'old', 1)
            new = self.fixture(root, 'new', 2)
            (root/'dashboard_current.json').write_text(json.dumps(new), encoding='utf-8')
            with patch('dashboard.data.read_database', return_value=self.data()) as reader:
                observed = inspect_generation(root, old)
            self.assertEqual(observed['revision'], 1)
            self.assertIn('old', str(reader.call_args.args[0]))

    def test_rejects_mixed_manifest_even_when_counts_match(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            pointer = self.fixture(root, 'one', 1)
            pointer['revision'] = 2
            with self.assertRaisesRegex(AssertionError, 'disagree'):
                inspect_generation(root, pointer)

    def test_rejects_dangling_evidence_even_when_row_counts_match(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            pointer = self.fixture(root, 'one', 1)
            data = self.data()
            data['links'].loc[0, 'event_id'] = 'missing-event'
            with patch('dashboard.data.read_database', return_value=data):
                with self.assertRaisesRegex(AssertionError, 'Dangling'):
                    inspect_generation(root, pointer)


if __name__ == '__main__':
    unittest.main()
