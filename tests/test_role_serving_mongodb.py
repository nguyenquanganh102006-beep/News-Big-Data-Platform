from copy import deepcopy
from datetime import datetime,timezone
import json
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'benchmark/roles'))
from serving_snapshot import canonical,encode_cell,file_digest,row_digest
from serving_mongodb import restore,validate


class Collection:
    def __init__(self):self.documents={}
    def create_index(self,*args,**kwargs):return 'private_test_index'
    def insert_one(self,document):
        if document['_id'] in self.documents:raise ValueError('duplicate _id')
        self.documents[document['_id']]=deepcopy(document)
        return SimpleNamespace(acknowledged=True,inserted_id=document['_id'])
    def insert_many(self,documents,ordered):
        assert ordered
        return SimpleNamespace(acknowledged=True,inserted_ids=[self.insert_one(doc).inserted_id for doc in documents])
    def find(self,query):
        return [deepcopy(doc) for doc in self.documents.values() if all(doc.get(k)==v for k,v in query.items())]
    def find_one(self,query):return next(iter(self.find(query)),None)
    def count_documents(self,query):return len(self.find(query))


class Database:
    def __init__(self):self.collections={}
    def list_collection_names(self):return list(self.collections)
    def create_collection(self,name):
        if name in self.collections:raise FileExistsError(name)
        self.collections[name]=Collection()
    def __getattr__(self,name):return self.collections[name]


class Client:
    def __init__(self):self.databases={}
    def __getitem__(self,name):return self.databases.setdefault(name,Database())


class MongoFactCodecTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.addCleanup(self.temp.cleanup)
        self.directory=Path(self.temp.name)
        self.client=Client();self.database='role_p3_'+'a'*32
        columns=[{'name':name,'sql_type':kind} for name,kind in
            [('id','BIGINT'),('body','VARCHAR'),('payload','JSON'),('ts','TIMESTAMPTZ')]]
        instant=datetime(2026,12,2,10,0,0,123456,tzinfo=timezone.utc)
        values=[(2**62+1,'English\u2029Tiếng Việt','null',instant),(0,'',None,None),(0,'',None,None)]
        self.rows=[[encode_cell(cell,column['sql_type']) for cell,column in zip(row,columns)] for row in values]
        payload=self.directory/'canonical_probe.jsonl'
        payload.write_text(''.join(canonical(row)+'\n' for row in self.rows),encoding='utf-8')
        manifest={'version':1,'namespace':'canonical_','objects':[{'name':'canonical_probe',
            'columns':columns,'rows':len(self.rows),'source_kind':'BASE TABLE','file':payload.name,
            'file_sha256':file_digest(payload),'logical_sha256':row_digest(columns,self.rows)}]}
        (self.directory/'manifest.json').write_text(json.dumps(manifest),encoding='utf-8')

    def test_lossless_documents_keep_duplicates_and_tagged_types(self):
        proof=restore(self.directory,self.client,self.database)
        self.assertEqual(proof['objects'],{'canonical_probe':3})
        docs=self.client[self.database].facts.documents
        self.assertEqual(len(docs),3)
        self.assertEqual(docs['canonical_probe:000000000000']['values']['id'],{'t':'int','v':str(2**62+1)})
        self.assertEqual(docs['canonical_probe:000000000000']['values']['ts']['v'],'2026-12-02T10:00:00.123456+00:00')
        self.assertNotEqual(docs['canonical_probe:000000000000']['values']['payload'],docs['canonical_probe:000000000001']['values']['payload'])

    def test_modified_document_fails_value_check(self):
        restore(self.directory,self.client,self.database)
        doc=self.client[self.database].facts.documents['canonical_probe:000000000000']
        doc['values']['body']={'t':'text','v':'changed'}
        with self.assertRaisesRegex(ValueError,'fact values differ'):validate(self.directory,self.client,self.database)

    def test_reimport_cannot_replace_existing_database(self):
        restore(self.directory,self.client,self.database)
        before=deepcopy(self.client[self.database].facts.documents)
        with self.assertRaises(FileExistsError):restore(self.directory,self.client,self.database)
        self.assertEqual(before,self.client[self.database].facts.documents)

    def test_corrupt_fixture_is_rejected_before_database_access(self):
        (self.directory/'canonical_probe.jsonl').write_text('[]\n',encoding='utf-8')
        with self.assertRaises(ValueError):restore(self.directory,self.client,self.database)
        self.assertFalse(self.client.databases)

    def test_other_database_names_are_refused(self):
        for name in ('admin','production','role_p3_'+'a'*31):
            with self.assertRaises(ValueError):restore(self.directory,self.client,name)
        self.assertFalse(self.client.databases)
