"""Lossless tagged document-fact staging, not a live MongoDB event writer.

Views are materialized documents. Type tags avoid silently truncating source
microsecond timestamps or coercing SQL NULL/JSON null/large integer values.
Native transaction behavior is tested separately on native event/link/review
documents; this tagged fact model is not a native query performance claim.
"""
import hashlib
import json
from pathlib import Path
import re

from serving_snapshot import canonical,load_object,row_digest


def check_database(value):
    if not re.fullmatch(r'role_p3_[0-9a-f]{32}',value):
        raise ValueError('Only private generated MongoDB databases are allowed')


def fixture(directory):
    directory=Path(directory)
    manifest=json.loads((directory/'manifest.json').read_text(encoding='utf-8'))
    if manifest['version']!=1 or manifest['namespace'] not in ('canonical_','provisional_'):
        raise ValueError('Unsupported MongoDB fact fixture')
    names=[spec['name'] for spec in manifest['objects']]
    if not names or len(set(names))!=len(names):raise ValueError('Missing or duplicate source objects')
    payloads=[]
    for spec in manifest['objects']:
        if not re.fullmatch(r'[a-z][a-z0-9_]*',spec['name']) or not spec['name'].startswith(manifest['namespace']):
            raise ValueError('Unsafe source object name')
        columns=[column['name'] for column in spec['columns']]
        if not columns or len(set(columns))!=len(columns):raise ValueError('Duplicate or missing source fields')
        payloads.append(load_object(directory,spec))
    return manifest,payloads


def manifest_hash(manifest):
    return hashlib.sha256(canonical(manifest).encode('utf-8')).hexdigest()


def restore(directory,client,database):
    check_database(database)
    manifest,payloads=fixture(directory)
    db=client[database]
    if db.list_collection_names():raise FileExistsError('Keep previous MongoDB fact database immutable')
    # Explicitly create collections even when every source object is empty.
    db.create_collection('facts');db.create_collection('manifest')
    db.facts.create_index([('object',1),('ordinal',1)],unique=True)
    for spec,rows in zip(manifest['objects'],payloads):
        columns=[column['name'] for column in spec['columns']]
        for offset in range(0,len(rows),250):
            documents=[{'_id':f'{spec["name"]}:{ordinal:012d}','object':spec['name'],
                'ordinal':ordinal,'values':dict(zip(columns,rows[ordinal]))}
                for ordinal in range(offset,min(offset+250,len(rows)))]
            response=db.facts.insert_many(documents,ordered=True)
            assert response.acknowledged and len(response.inserted_ids)==len(documents)
    response=db.manifest.insert_one({'_id':'fixture','manifest':manifest,'manifest_sha256':manifest_hash(manifest)})
    assert response.acknowledged
    return validate(directory,client,database)


def validate(directory,client,database):
    check_database(database)
    manifest,_=fixture(directory)
    db=client[database]
    if set(db.list_collection_names())!={'facts','manifest'}:raise ValueError('MongoDB collection set differs')
    stored=db.manifest.find_one({'_id':'fixture'})
    if (not stored or db.manifest.count_documents({})!=1 or stored['manifest']!=manifest
            or stored['manifest_sha256']!=manifest_hash(manifest)):
        raise ValueError('MongoDB fixture manifest differs')
    expected={spec['name']:spec for spec in manifest['objects']}
    grouped={name:[] for name in expected};ordinals={name:set() for name in expected}
    for document in db.facts.find({}):
        name=document['object']
        if name not in expected:raise ValueError('Unexpected MongoDB source object')
        spec=expected[name];ordinal=document['ordinal']
        if (type(ordinal) is not int or not 0<=ordinal<spec['rows'] or ordinal in ordinals[name]
                or document['_id']!=f'{name}:{ordinal:012d}'):
            raise ValueError('Duplicate or invalid MongoDB fact identity')
        columns=[column['name'] for column in spec['columns']]
        if set(document['values'])!=set(columns):raise ValueError('MongoDB fact fields differ')
        grouped[name].append([document['values'][column] for column in columns]);ordinals[name].add(ordinal)
    for name,spec in expected.items():
        if len(grouped[name])!=spec['rows'] or row_digest(spec['columns'],grouped[name])!=spec['logical_sha256']:
            raise ValueError('MongoDB fact values differ: '+name)
    return {'status':'passed','objects':{name:len(rows) for name,rows in grouped.items()},
        'manifest_sha256':manifest_hash(manifest),
        'scope':'Complete tagged typed document facts; source views materialized; no native aggregation, live writer or performance-selection claim'}
