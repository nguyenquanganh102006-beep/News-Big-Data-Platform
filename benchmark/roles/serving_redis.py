"""Typed immutable Redis fact generations with a WATCH/CAS publication pointer.

Redis EXEC runtime errors do not roll back other commands. Fact staging is
therefore unpublished until independently validated; this is a snapshot-serving
control, not a native transactional Gold writer or query benchmark.
"""
import json
import re

# These two helpers only verify local typed fixture files; no CouchDB API is used.
from serving_couchdb import fixture,manifest_hash
from serving_snapshot import canonical,row_digest


def prefix(namespace,generation):
    if not re.fullmatch(r'role:p3:[0-9a-f]{32}',namespace):raise ValueError('Expected private Redis namespace')
    if not re.fullmatch(r'[0-9a-f]{32}',generation):raise ValueError('Invalid Redis generation')
    return namespace+':generation:'+generation


def stage(directory,client,namespace,generation):
    root=prefix(namespace,generation)
    manifest,payloads=fixture(directory);checksum=manifest_hash(manifest)
    if not client.set(root+':claim',checksum,nx=True):raise FileExistsError('Redis generation already reserved')
    for spec,rows in zip(manifest['objects'],payloads):
        for offset in range(0,len(rows),250):
            batch={f'{spec["name"]}:{ordinal:012d}':canonical(rows[ordinal])
                   for ordinal in range(offset,min(offset+250,len(rows)))}
            if client.hset(root+':rows',mapping=batch)!=len(batch):
                raise ValueError('Redis generation overwrote existing rows')
    stored={'manifest':manifest,'manifest_sha256':checksum}
    assert client.set(root+':manifest',canonical(stored),nx=True)
    return validate(directory,client,namespace,generation)


def validate(directory,client,namespace,generation):
    root=prefix(namespace,generation);manifest,_=fixture(directory)
    checksum=manifest_hash(manifest);raw=client.get(root+':manifest')
    if raw is None:raise ValueError('Redis generation has no complete manifest')
    stored=json.loads(raw)
    if (stored['manifest']!=manifest or stored['manifest_sha256']!=checksum
            or client.get(root+':claim')!=checksum):
        raise ValueError('Redis generation manifest differs')
    expected={spec['name']:spec for spec in manifest['objects']}
    grouped={name:[] for name in expected};seen={name:set() for name in expected}
    for field,value in client.hgetall(root+':rows').items():
        name,ordinal_text=field.rsplit(':',1)
        if name not in expected:raise ValueError('Unexpected Redis source object')
        ordinal=int(ordinal_text);spec=expected[name]
        if (not 0<=ordinal<spec['rows'] or ordinal in seen[name]
                or field!=f'{name}:{ordinal:012d}'):
            raise ValueError('Invalid Redis fact identity')
        row=json.loads(value)
        if not isinstance(row,list) or len(row)!=len(spec['columns']):raise ValueError('Redis fact fields differ')
        grouped[name].append(row);seen[name].add(ordinal)
    for name,spec in expected.items():
        if len(grouped[name])!=spec['rows'] or row_digest(spec['columns'],grouped[name])!=spec['logical_sha256']:
            raise ValueError('Redis logical fact values differ: '+name)
    return {'status':'passed','generation':generation,'manifest_sha256':checksum,
        'objects':{name:len(rows) for name,rows in grouped.items()},
        'scope':'Complete typed KV facts under immutable generation; views materialized; no live Gold writer or query performance claim'}


def publish(directory,client,namespace,generation,expected_revision=0):
    proof=validate(directory,client,namespace,generation)
    if type(expected_revision) is not int or expected_revision<0:raise ValueError('Invalid publication revision')
    current=namespace+':current'
    with client.pipeline(transaction=True) as pipeline:
        pipeline.watch(current)
        raw=pipeline.get(current)
        old=json.loads(raw) if raw is not None else None
        revision=old['revision'] if old is not None else 0
        if type(revision) is not int or revision!=expected_revision:
            raise ValueError('Redis publication revision conflict')
        value={'generation':generation,'revision':revision+1,'manifest_sha256':proof['manifest_sha256']}
        pipeline.multi();pipeline.set(current,canonical(value))
        if pipeline.execute()!=[True]:raise ValueError('Redis publication not acknowledged')
    return value


def read_current(client,namespace):
    # Validate namespace before even reading a key outside the fixture API.
    prefix(namespace,'0'*32)
    raw=client.get(namespace+':current')
    if raw is None:raise ValueError('No published Redis generation')
    value=json.loads(raw);root=prefix(namespace,value['generation'])
    if type(value['revision']) is not int or value['revision']<1:raise ValueError('Invalid published Redis revision')
    stored=json.loads(client.get(root+':manifest'))
    if (stored['manifest_sha256']!=value['manifest_sha256']
            or manifest_hash(stored['manifest'])!=value['manifest_sha256']
            or client.get(root+':claim')!=value['manifest_sha256']):
        raise ValueError('Published Redis manifest differs')
    return value
