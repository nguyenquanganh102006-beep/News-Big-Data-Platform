from copy import deepcopy
from pathlib import Path
import sys
import tempfile
import unittest
from urllib.error import HTTPError

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'benchmark/roles'))
from serving_snapshot import export_duckdb
from serving_couchdb import stage, validate, publish, read_current


class MemoryDocuments:
    """Model per-document revision checks; deliberately no bulk transaction."""
    def __init__(self):
        self.documents = {}

    def get(self, database, name):
        if name not in self.documents:
            raise HTTPError(name, 404, 'missing', None, None)
        return deepcopy(self.documents[name])

    def put(self, database, doc):
        old = self.documents.get(doc['_id'])
        if old and doc.get('_rev') != old['_rev']:
            raise HTTPError(doc['_id'], 409, 'conflict', None, None)
        value = deepcopy(doc)
        value['_rev'] = str(int(old['_rev']) + 1 if old else 1)
        self.documents[doc['_id']] = value
        return {'ok': True, 'id': doc['_id'], 'rev': value['_rev']}

    def bulk(self, database, docs):
        replies = []
        for doc in docs:
            try:
                replies.append(self.put(database, doc))
            except HTTPError:
                replies.append({'id': doc['_id'], 'error': 'conflict'})
        return replies

    def rows(self, database, generation):
        return [deepcopy(doc) for name, doc in self.documents.items()
                if name.startswith('row:' + generation + ':')]


class CouchDocumentTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.home = Path(self.temp.name)
        source = self.home / 'source.duckdb'
        with duckdb.connect(str(source)) as db:
            db.execute('CREATE TABLE canonical_probe(id BIGINT,body VARCHAR,payload JSON,deaths INTEGER)')
            db.execute("INSERT INTO canonical_probe VALUES (1,?,JSON 'null',NULL),(2,'',NULL,0),(2,'',NULL,0)",
                       ['English\u2029Tiếng Việt'])
        self.fixture = self.home / 'fixture'
        export_duckdb(source, self.fixture, 'canonical_')
        self.client = MemoryDocuments()
        self.database = 'role_p3_' + 'a' * 32
        self.generation = 'b' * 32

    def test_roundtrip_duplicates_nulls_and_stale_pointer(self):
        proof = stage(self.fixture, self.client, self.database, self.generation)
        self.assertEqual(proof['objects']['canonical_probe'], 3)
        first = publish(self.fixture, self.client, self.database, self.generation)
        publish(self.fixture, self.client, self.database, self.generation, first['rev'])
        with self.assertRaises(HTTPError) as error:
            publish(self.fixture, self.client, self.database, self.generation, first['rev'])
        self.assertEqual(error.exception.code, 409)
        self.assertEqual(read_current(self.client, self.database)['generation'], self.generation)

    def test_partial_bulk_generation_cannot_be_published(self):
        stage(self.fixture, self.client, self.database, self.generation)
        publish(self.fixture, self.client, self.database, self.generation)
        before = read_current(self.client, self.database)
        other = 'c' * 32
        # First row already exists; subsequent rows can succeed in the same
        # bulk request. The adapter must inspect each reply and refuse publish.
        name = f'row:{other}:canonical_probe:000000000000'
        self.client.put(self.database, {'_id': name})
        with self.assertRaisesRegex(ValueError, 'bulk write incomplete'):
            stage(self.fixture, self.client, self.database, other)
        self.assertTrue(any(doc.get('generation') == other for doc in self.client.documents.values()))
        self.assertNotIn('manifest:' + other, self.client.documents)
        with self.assertRaises(HTTPError):
            publish(self.fixture, self.client, self.database, other, before['_rev'])
        self.assertEqual(read_current(self.client, self.database), before)

    def test_changed_document_blocks_publication(self):
        stage(self.fixture, self.client, self.database, self.generation)
        row = next(doc for doc in self.client.documents.values() if doc.get('kind') == 'fact')
        row['values']['deaths'] = {'t': 'int', 'v': '999'}
        with self.assertRaisesRegex(ValueError, 'logical facts differ'):
            publish(self.fixture, self.client, self.database, self.generation)
        self.assertNotIn('current', self.client.documents)

    def test_corrupt_input_has_no_database_writes(self):
        payload = next(self.fixture.glob('*.jsonl'))
        payload.write_text('[]\n', encoding='utf-8')
        with self.assertRaises(ValueError):
            stage(self.fixture, self.client, self.database, self.generation)
        self.assertFalse(self.client.documents)

    def test_reader_rejects_changed_published_manifest(self):
        stage(self.fixture, self.client, self.database, self.generation)
        publish(self.fixture, self.client, self.database, self.generation)
        stored = self.client.documents['manifest:' + self.generation]
        stored['manifest']['objects'][0]['rows'] += 1
        with self.assertRaisesRegex(ValueError, 'pointer differs'):
            read_current(self.client, self.database)
