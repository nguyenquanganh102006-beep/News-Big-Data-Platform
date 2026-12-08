import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'benchmark/roles'))
from serving_snapshot import canonical,encode_cell,file_digest,row_digest
from serving_redis import prefix,stage,validate,publish,read_current


class WatchConflict(RuntimeError):pass


class Pipeline:
    def __init__(self,client):self.client=client;self.watched={};self.queued=[]
    def __enter__(self):return self
    def __exit__(self,*args):pass
    def watch(self,key):self.watched[key]=self.client.versions.get(key,0)
    def get(self,key):return self.client.get(key)
    def multi(self):pass
    def set(self,key,value):self.queued.append((key,value));return self
    def execute(self):
        if self.client.before_exec:
            action=self.client.before_exec;self.client.before_exec=None;action()
        if any(self.client.versions.get(key,0)!=version for key,version in self.watched.items()):
            raise WatchConflict('watched key changed')
        return [self.client.set(key,value) for key,value in self.queued]


class Client:
    """Key/value and WATCH model only; no Redis process or AOF is simulated."""
    def __init__(self):self.values={};self.hashes={};self.versions={};self.before_exec=None
    def set(self,key,value,nx=False):
        if nx and (key in self.values or key in self.hashes):return None
        self.values[key]=value;self.versions[key]=self.versions.get(key,0)+1
        return True
    def get(self,key):return self.values.get(key)
    def hset(self,key,mapping):
        target=self.hashes.setdefault(key,{})
        count=len(set(mapping)-set(target));target.update(mapping)
        self.versions[key]=self.versions.get(key,0)+1
        return count
    def hgetall(self,key):return dict(self.hashes.get(key,{}))
    def pipeline(self,transaction):
        assert transaction
        return Pipeline(self)


class RedisGenerationTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.addCleanup(self.temp.cleanup)
        home=Path(self.temp.name);self.first=home/'first';self.second=home/'second'
        self.client=Client();self.namespace='role:p3:'+'a'*32
        self.g1='b'*32;self.g2='c'*32
        for directory,text in ((self.first,'English\u2029Tiếng Việt'),(self.second,'Updated')):
            directory.mkdir()
            columns=[{'name':name,'sql_type':kind} for name,kind in [('id','BIGINT'),('body','VARCHAR'),('payload','JSON')]]
            source=[(2**62+1,text,'null'),(0,'',None),(0,'',None)]
            rows=[[encode_cell(value,col['sql_type']) for value,col in zip(row,columns)] for row in source]
            payload=directory/'canonical_probe.jsonl';payload.write_text(''.join(canonical(row)+'\n' for row in rows),encoding='utf-8')
            manifest={'version':1,'namespace':'canonical_','objects':[{'name':'canonical_probe','source_kind':'BASE TABLE',
                'columns':columns,'rows':3,'file':payload.name,'file_sha256':file_digest(payload),'logical_sha256':row_digest(columns,rows)}]}
            (directory/'manifest.json').write_text(json.dumps(manifest),encoding='utf-8')

    def initial(self):
        stage(self.first,self.client,self.namespace,self.g1)
        return publish(self.first,self.client,self.namespace,self.g1)

    def test_changed_generation_retains_exact_old_facts_and_duplicates(self):
        self.initial();stage(self.second,self.client,self.namespace,self.g2)
        publish(self.second,self.client,self.namespace,self.g2,1)
        self.assertEqual(read_current(self.client,self.namespace)['generation'],self.g2)
        self.assertEqual(validate(self.first,self.client,self.namespace,self.g1)['objects'],{'canonical_probe':3})
        first=self.client.hgetall(prefix(self.namespace,self.g1)+':rows')
        second=self.client.hgetall(prefix(self.namespace,self.g2)+':rows')
        self.assertNotEqual(first['canonical_probe:000000000000'],second['canonical_probe:000000000000'])

    def test_stale_revision_cannot_replace_current(self):
        self.initial();stage(self.second,self.client,self.namespace,self.g2)
        publish(self.second,self.client,self.namespace,self.g2,1)
        before=read_current(self.client,self.namespace)
        with self.assertRaisesRegex(ValueError,'revision conflict'):
            publish(self.first,self.client,self.namespace,self.g1,1)
        self.assertEqual(read_current(self.client,self.namespace),before)

    def test_concurrent_watched_writer_is_not_overwritten(self):
        stage(self.first,self.client,self.namespace,self.g1)
        other=stage(self.second,self.client,self.namespace,self.g2)
        value={'generation':self.g2,'revision':1,'manifest_sha256':other['manifest_sha256']}
        self.client.before_exec=lambda:self.client.set(self.namespace+':current',canonical(value))
        with self.assertRaises(WatchConflict):publish(self.first,self.client,self.namespace,self.g1)
        self.assertEqual(read_current(self.client,self.namespace),value)

    def test_incomplete_generation_stays_unpublished(self):
        before=self.initial();root=prefix(self.namespace,self.g2)
        self.client.set(root+':claim','partial');self.client.hset(root+':rows',mapping={'partial':'[]'})
        with self.assertRaisesRegex(ValueError,'no complete manifest'):
            publish(self.second,self.client,self.namespace,self.g2,1)
        self.assertEqual(read_current(self.client,self.namespace),before)

    def test_changed_staged_row_blocks_publish(self):
        stage(self.first,self.client,self.namespace,self.g1)
        root=prefix(self.namespace,self.g1)
        self.client.hashes[root+':rows']['canonical_probe:000000000000']='[]'
        with self.assertRaisesRegex(ValueError,'fact fields differ'):
            publish(self.first,self.client,self.namespace,self.g1)
        self.assertIsNone(self.client.get(self.namespace+':current'))

    def test_corrupt_fixture_has_no_server_writes(self):
        (self.first/'canonical_probe.jsonl').write_text('[]\n',encoding='utf-8')
        with self.assertRaises(ValueError):stage(self.first,self.client,self.namespace,self.g1)
        self.assertFalse(self.client.values or self.client.hashes)

    def test_foreign_namespace_is_refused(self):
        with self.assertRaises(ValueError):stage(self.first,self.client,'production',self.g1)
        self.assertFalse(self.client.values or self.client.hashes)
