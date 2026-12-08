"""Full typed logical Gold import control, not the live event writer or W6."""
import json
from pathlib import Path
import re

from serving_duckdb import identifier,sql_type
from serving_snapshot import decode_cell,encode_cell,load_object,row_digest


def namespace(value):
    if not re.fullmatch(r'role_p3_[a-f0-9]{32}',value):raise ValueError('Fresh private P3 schema required')
    return identifier(value)


def pg_type(value):
    sql_type(value)
    base=value[:-2] if value.endswith('[]') else value
    return {'DOUBLE':'DOUBLE PRECISION'}.get(base,base)+('[]' if value.endswith('[]') else '')


def validate(directory,connection,schema):
    quoted=namespace(schema);directory=Path(directory)
    manifest=json.loads((directory/'manifest.json').read_text(encoding='utf-8'))
    actual={row[0] for row in connection.execute('SELECT table_name FROM information_schema.tables WHERE table_schema=%s',(schema,)).fetchall()}
    if actual!={item['name'] for item in manifest['objects']}:raise ValueError('Serving object set differs')
    checked={}
    for spec in manifest['objects']:
        load_object(directory,spec)
        names=[item['name'] for item in spec['columns']]
        actual_names=[row[0] for row in connection.execute('SELECT column_name FROM information_schema.columns WHERE table_schema=%s AND table_name=%s ORDER BY ordinal_position',(schema,spec['name'])).fetchall()]
        if actual_names!=names:raise ValueError('Serving columns differ')
        # JSON text preserves the distinction between a present JSON null and
        # SQL NULL; a driver's automatic JSON loader otherwise returns None for both.
        projection=','.join(identifier(col['name'])+('::text' if col['sql_type']=='JSON' else '') for col in spec['columns'])
        values=connection.execute('SELECT '+projection+' FROM '+quoted+'.'+identifier(spec['name'])).fetchall()
        rows=[[encode_cell(cell,column['sql_type']) for cell,column in zip(row,spec['columns'])] for row in values]
        if len(rows)!=spec['rows'] or row_digest(spec['columns'],rows)!=spec['logical_sha256']:
            raise ValueError('Serving facts differ: '+spec['name'])
        checked[spec['name']]=len(rows)
    return {'status':'passed','objects':checked,'scope':'Typed logical facts; source views materialized, no constraints/live-writer/W6 or performance ranking claim'}


def restore(directory,connection,schema):
    directory=Path(directory);quoted=namespace(schema)
    if not connection.autocommit:raise ValueError('Autocommit connection required around an explicit whole-import transaction')
    manifest=json.loads((directory/'manifest.json').read_text(encoding='utf-8'))
    if manifest['version']!=1 or manifest['namespace'] not in ('canonical_','provisional_'):raise ValueError('Unsupported Gold fixture')
    objects=manifest['objects'];names=[spec['name'] for spec in objects]
    if not names or len(names)!=len(set(names)):raise ValueError('Missing/duplicate serving objects')
    payloads=[]
    for spec in objects:
        if not spec['name'].startswith(manifest['namespace']):raise ValueError('Wrong Gold namespace')
        identifier(spec['name'])
        for column in spec['columns']:identifier(column['name']);pg_type(column['sql_type'])
        payloads.append(load_object(directory,spec))
    connection.execute("SET TIME ZONE 'UTC'")
    connection.execute('SET synchronous_commit=on')
    with connection.transaction():
        # Never replace an existing schema. PostgreSQL rolls this DDL and all
        # rows back together if any insert or full value check raises.
        connection.execute('CREATE SCHEMA '+quoted)
        for spec,rows in zip(objects,payloads):
            columns=spec['columns'];table=quoted+'.'+identifier(spec['name'])
            definitions=','.join(identifier(col['name'])+' '+pg_type(col['sql_type']) for col in columns)
            connection.execute('CREATE TABLE '+table+' ('+definitions+')')
            marks=','.join('%s::json' if col['sql_type']=='JSON' else '%s' for col in columns)
            with connection.cursor() as cursor:
                for offset in range(0,len(rows),1000):
                    cursor.executemany('INSERT INTO '+table+' VALUES ('+marks+')',
                        [[decode_cell(cell) for cell in row] for row in rows[offset:offset+1000]])
        report=validate(directory,connection,schema)
    return {**report,'schema':schema,'committed':True}
