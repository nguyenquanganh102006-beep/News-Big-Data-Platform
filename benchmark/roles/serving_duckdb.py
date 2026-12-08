"""DuckDB logical serving import control, not an event-writer implementation.

Views are materialized facts here. This controls value preservation for future
P3 imports; it does not reproduce view SQL, indexes, transactions or W6 queries.
"""
import json
from pathlib import Path
import re

import duckdb

from serving_snapshot import decode_cell, encode_cell, load_object, row_digest


def identifier(value):
    if not re.fullmatch(r'[a-z][a-z0-9_]*',value):
        raise ValueError('Unsafe serving identifier')
    return '"'+value+'"'


def sql_type(value):
    # Deliberately limited to the actual logical Gold types and scalar fixtures.
    if not re.fullmatch(r'(?:VARCHAR|JSON|BIGINT|INTEGER|DOUBLE|BOOLEAN|DATE|TIMESTAMP|TIMESTAMPTZ|TIMESTAMP WITH TIME ZONE|DECIMAL\([0-9]+,[0-9]+\))(?:\[\])?',value):
        raise ValueError('Unsupported serving SQL type: '+value)
    return value


def restore(directory,destination):
    directory=Path(directory).resolve();destination=Path(destination).resolve()
    manifest=json.loads((directory/'manifest.json').read_text(encoding='utf-8'))
    if manifest['version']!=1 or manifest['namespace'] not in ('canonical_','provisional_'):
        raise ValueError('Unsupported serving fixture')
    if destination.exists():raise FileExistsError(destination)
    objects=manifest['objects']
    names=[item['name'] for item in objects]
    if not names or len(set(names))!=len(names):raise ValueError('Missing or duplicate serving objects')
    # Verify all fixture payloads before creating a candidate database.
    payloads=[]
    for spec in objects:
        if not spec['name'].startswith(manifest['namespace']):raise ValueError('Wrong Gold namespace')
        identifier(spec['name'])
        for column in spec['columns']:identifier(column['name']);sql_type(column['sql_type'])
        payloads.append(load_object(directory,spec))
    destination.parent.mkdir(parents=True,exist_ok=True)
    with duckdb.connect(str(destination)) as db:
        db.execute("SET TimeZone='UTC'");db.execute('BEGIN')
        for spec,rows in zip(objects,payloads):
            columns=spec['columns']
            # Fact staging intentionally leaves constraints/derived-view behavior
            # for the real serving adapter. Preserve every value, including NULL.
            definitions=','.join(identifier(col['name'])+' '+sql_type(col['sql_type']) for col in columns)
            db.execute('CREATE TABLE '+identifier(spec['name'])+' ('+definitions+')')
            statement='INSERT INTO '+identifier(spec['name'])+' VALUES ('+','.join('?' for _ in columns)+')'
            for offset in range(0,len(rows),1000):
                db.executemany(statement,[[decode_cell(cell) for cell in row] for row in rows[offset:offset+1000]])
        db.execute('COMMIT');db.execute('CHECKPOINT')
    return validate(directory,destination)


def validate(directory,destination):
    directory=Path(directory)
    manifest=json.loads((directory/'manifest.json').read_text(encoding='utf-8'))
    checked={}
    with duckdb.connect(str(destination),read_only=True) as db:
        db.execute("SET TimeZone='UTC'")
        actual={row[0] for row in db.execute("SELECT table_name FROM information_schema.tables WHERE table_schema='main'").fetchall()}
        if actual!={item['name'] for item in manifest['objects']}:raise ValueError('Serving object set differs')
        for spec in manifest['objects']:
            load_object(directory,spec)
            fields=db.execute('DESCRIBE '+identifier(spec['name'])).fetchall()
            expected=[(col['name'],col['sql_type']) for col in spec['columns']]
            if [(row[0],row[1]) for row in fields]!=expected:raise ValueError('Serving value schema differs')
            rows=[[encode_cell(cell,column['sql_type']) for cell,column in zip(row,spec['columns'])]
                  for row in db.execute('SELECT * FROM '+identifier(spec['name'])).fetchall()]
            if len(rows)!=spec['rows'] or row_digest(spec['columns'],rows)!=spec['logical_sha256']:
                raise ValueError('Serving facts differ: '+spec['name'])
            checked[spec['name']]=len(rows)
    return {'status':'passed','objects':checked,
            'scope':'Typed logical fact roundtrip only; source views materialized, no constraints/writer/query benchmark claim'}
