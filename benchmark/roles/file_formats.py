"""Comparable nullable-string raw storage adapters; no NLP or serving claims.

All formats use the same UTF-8 logical schema. The common uncompressed profile
isolates formats; compressed profiles require a separately declared experiment.
Avro projection scans full records; this cost must remain in read timing.
"""
import hashlib
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.orc as orc
import pyarrow.parquet as parquet


def raw_schema(names):
    if len(names)!=len(set(names)):
        raise ValueError('Repeated raw field')
    return pa.schema([pa.field(name,pa.string(),nullable=True) for name in names])


def logical_digest(table):
    """Order-sensitive values hash, preserving null vs empty and all Unicode."""
    value=hashlib.sha256()
    value.update(json.dumps(table.column_names,ensure_ascii=False).encode('utf-8'))
    for batch in table.to_batches(max_chunksize=1024):
        for row in batch.to_pylist():
            encoded=json.dumps([row[name] for name in table.column_names],ensure_ascii=False,
                               separators=(',',':')).encode('utf-8')
            value.update(len(encoded).to_bytes(8,'big'));value.update(encoded)
    return value.hexdigest()


class RawFormat:
    def __init__(self,name,columns):
        if name not in ('parquet','orc','avro'):raise ValueError('Unsupported format')
        self.name=name;self.schema=raw_schema(columns)
        if name=='avro':
            import fastavro
            self.avro=fastavro
            self.avro_schema=fastavro.parse_schema({'type':'record','name':'RawArticle',
                'namespace':'news.roles','fields':[{'name':name,'type':['null','string'],'default':None}
                                                  for name in columns]})

    def write(self,path,table):
        path=Path(path)
        if path.exists():raise FileExistsError(path)
        if table.column_names!=self.schema.names:raise ValueError('Raw fields differ')
        table=table.cast(self.schema,safe=True)
        if self.name=='parquet':
            parquet.write_table(table,path,compression='NONE',use_dictionary=False,
                                row_group_size=2048,write_statistics=True)
        elif self.name=='orc':
            orc.write_table(table,path,compression='uncompressed',dictionary_key_size_threshold=0,
                            stripe_size=16*1024*1024)
        else:
            with path.open('wb') as stream:
                self.avro.writer(stream,self.avro_schema,
                    (row for batch in table.to_batches(max_chunksize=1024) for row in batch.to_pylist()),
                    codec='null',strict=True)

    def read(self,path,columns=None):
        names=self.schema.names if columns is None else list(columns)
        if len(names)!=len(set(names)) or set(names)-set(self.schema.names):
            raise ValueError('Invalid projection')
        schema=raw_schema(names)
        if self.name=='parquet':table=parquet.read_table(path,columns=names)
        elif self.name=='orc':table=orc.read_table(path,columns=names)
        else:
            with Path(path).open('rb') as stream:
                table=pa.Table.from_pylist([{name:row[name] for name in names}
                                            for row in self.avro.reader(stream)],schema=schema)
        # ORC returns projected fields in stored schema order; normalize the
        # requested order explicitly, as Parquet and Avro already do.
        return table.select(names).cast(schema,safe=True)
