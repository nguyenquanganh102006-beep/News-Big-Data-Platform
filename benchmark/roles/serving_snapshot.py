"""Loss-checked logical Gold fixtures for future serving-store comparisons.

This exports all columns/rows of base tables AND derived views. It does not run
a database candidate or prove that a foreign backend is a drop-in event store.
Rows form a multiset: physical SQL row order is irrelevant, duplicates are not.
"""
import base64
from datetime import date,datetime,timezone
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import re
import struct

import duckdb


def pack(value):
    if value is None:return {'t':'null'}
    if isinstance(value,bool):return {'t':'bool','v':value}
    if isinstance(value,int):return {'t':'int','v':str(value)}
    if isinstance(value,float):return {'t':'float64','v':struct.pack('>d',value).hex()}
    if isinstance(value,str):return {'t':'text','v':value}
    if isinstance(value,datetime):
        aware=value.tzinfo is not None and value.utcoffset() is not None
        return {'t':'instant' if aware else 'local_datetime',
                'v':(value.astimezone(timezone.utc) if aware else value).isoformat(timespec='microseconds')}
    if isinstance(value,date):return {'t':'date','v':value.isoformat()}
    if isinstance(value,Decimal):return {'t':'decimal','v':str(value)}
    if isinstance(value,(bytes,bytearray,memoryview)):return {'t':'bytes','v':base64.b64encode(bytes(value)).decode('ascii')}
    if isinstance(value,(list,tuple)):return {'t':'list','v':[pack(item) for item in value]}
    if isinstance(value,dict):
        if not all(isinstance(key,str) for key in value):raise TypeError('Non-string JSON/map key')
        return {'t':'map','v':{key:pack(item) for key,item in sorted(value.items())}}
    raise TypeError('Unsupported serving value: '+type(value).__name__)


def unpack(value):
    tag=value['t']
    if tag=='null':return None
    item=value.get('v')
    if tag in ('text','bool'):return item
    if tag=='int':return int(item)
    if tag=='float64':return struct.unpack('>d',bytes.fromhex(item))[0]
    if tag in ('instant','local_datetime'):return datetime.fromisoformat(item)
    if tag=='date':return date.fromisoformat(item)
    if tag=='decimal':return Decimal(item)
    if tag=='bytes':return base64.b64decode(item,validate=True)
    if tag=='list':return [unpack(part) for part in item]
    if tag=='map':return {key:unpack(part) for key,part in item.items()}
    raise ValueError('Unknown serving value tag: '+tag)


def json_value(value):
    def pairs(items):
        result={}
        for key,item in items:
            if key in result:raise ValueError('Duplicate JSON keys cannot be silently normalized')
            result[key]=item
        return result
    def invalid(value):raise ValueError('Non-standard JSON number: '+value)
    return json.loads(value,object_pairs_hook=pairs,parse_constant=invalid) if isinstance(value,str) else value


def encode_cell(value,sql_type):
    # SQL NULL differs from a present JSON value containing JSON null.
    if value is None:return pack(None)
    if sql_type=='JSON':return {'t':'json','v':pack(json_value(value))}
    return pack(value)


def decode_cell(value):
    if value['t']=='json':return json.dumps(unpack(value['v']),ensure_ascii=False,sort_keys=True,separators=(',',':'))
    return unpack(value)


def canonical(value):return json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(',',':'))


def row_digest(columns,rows):
    checksum=hashlib.sha256(canonical(columns).encode('utf-8'))
    for row in sorted(canonical(row) for row in rows):
        data=row.encode('utf-8');checksum.update(len(data).to_bytes(8,'big'));checksum.update(data)
    return checksum.hexdigest()


def file_digest(path):
    checksum=hashlib.sha256()
    with Path(path).open('rb') as stream:
        for chunk in iter(lambda:stream.read(1024*1024),b''):checksum.update(chunk)
    return checksum.hexdigest()


def export_duckdb(source,destination,prefix):
    if prefix not in ('canonical_','provisional_'):raise ValueError('Unknown Gold namespace')
    source=Path(source).resolve();destination=Path(destination).resolve()
    if destination.exists():raise FileExistsError(destination)
    before=file_digest(source);destination.mkdir(parents=True,exist_ok=False)
    objects=[]
    with duckdb.connect(str(source),read_only=True) as db:
        db.execute("SET TimeZone='UTC'");db.execute('BEGIN')
        names=db.execute("SELECT table_name,table_type FROM information_schema.tables WHERE table_schema='main' ORDER BY table_name").fetchall()
        for name,kind in names:
            if not name.startswith(prefix):continue
            if not re.fullmatch(r'[a-z0-9_]+',name):raise ValueError('Unexpected Gold object identifier')
            fields=db.execute("PRAGMA table_info('"+name+"')").fetchall()
            columns=[{'name':row[1],'sql_type':row[2],'nullable':not row[3],
                      'primary_key':bool(row[5]),'default_sql':row[4]} for row in fields]
            if any(column['sql_type']=='TIMESTAMP_NS' for column in columns):raise TypeError('Nanosecond timestamps need an Arrow-native adapter; do not truncate to Python microseconds')
            rows=[[encode_cell(cell,column['sql_type']) for cell,column in zip(row,columns)]
                  for row in db.execute('SELECT * FROM "'+name+'"').fetchall()]
            output=destination/(name+'.jsonl')
            with output.open('w',encoding='utf-8',newline='\n') as stream:
                for row in sorted(canonical(row) for row in rows):stream.write(row+'\n')
            objects.append({'name':name,'source_kind':kind,'columns':columns,'rows':len(rows),
                'file':output.name,'file_sha256':file_digest(output),'logical_sha256':row_digest(columns,rows)})
        db.execute('COMMIT')
    if not objects:raise ValueError('No matching Gold objects found')
    assert file_digest(source)==before,'Source Gold changed while exporting its fixture'
    manifest={'version':1,'source':str(source),'source_sha256':before,'namespace':prefix,'objects':objects,
        'scope':'Complete typed logical serving fixture, including materialized view facts; no target-backend or performance claim',
        'json_policy':'Preserve SQL NULL vs JSON null; JSON object key order ignored, array order retained; plain text is never parsed as JSON'}
    # Publish the manifest last; a partial fixture has no usable manifest.
    (destination/'manifest.json').write_text(json.dumps(manifest,ensure_ascii=False,indent=2),encoding='utf-8')
    return manifest


def load_object(directory,spec):
    directory=Path(directory).resolve()
    path=directory/spec['file']
    if path.resolve().parent!=directory or path.is_symlink() or file_digest(path)!=spec['file_sha256']:
        raise ValueError('Unsafe or changed serving fixture payload')
    # Physical LF records: never splitlines(), which splits legal U+2029 text.
    with path.open(encoding='utf-8') as stream:rows=[json.loads(line) for line in stream]
    if len(rows)!=spec['rows'] or any(len(row)!=len(spec['columns']) for row in rows):raise ValueError('Serving fixture cardinality differs')
    if row_digest(spec['columns'],rows)!=spec['logical_sha256']:raise ValueError('Serving fixture logical hash differs')
    return rows
