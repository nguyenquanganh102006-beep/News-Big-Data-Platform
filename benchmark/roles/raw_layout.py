"""Immutable, month-partitioned Parquet layout for local/HDFS comparisons.

The same Arrow filesystem API, UTF-8 schema and Parquet options are used for
both backends. A manifest retains original row positions; partitioning must not
silently reorder replay. No publication, NLP, deletion or in-place update here.
"""
from datetime import datetime,timezone
import hashlib
import json
import os
from pathlib import Path,PurePosixPath

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.fs as afs
import pyarrow.parquet as parquet

from file_formats import raw_schema


def month(value):
    if value is None:return 'undated'
    try:
        stamp=datetime.fromisoformat(value.replace('Z','+00:00'))
        if stamp.tzinfo is None:return 'undated'
        return stamp.astimezone(timezone.utc).strftime('%Y-%m')
    except (ValueError,TypeError):return 'undated'


def layout(table,shard_rows):
    if shard_rows<=0 or not table.num_rows:raise ValueError('Positive shard size and nonempty input required')
    groups={}
    for ordinal,value in enumerate(table['pub_date'].to_pylist()):
        groups.setdefault(month(value),[]).append(ordinal)
    return [{'month':key,'ordinals':indices[offset:offset+shard_rows]}
            for key,indices in sorted(groups.items()) for offset in range(0,len(indices),shard_rows)]


def safe_relative(value):
    path=PurePosixPath(value)
    if path.is_absolute() or '..' in path.parts or str(path)!=value:raise ValueError('Unsafe manifest path')
    return path


class ParquetLayout:
    def __init__(self,filesystem,root):
        self.fs=filesystem;self.root=str(PurePosixPath(root))
        local_windows=os.name=='nt' and isinstance(filesystem,afs.LocalFileSystem) and Path(self.root).is_absolute()
        if not PurePosixPath(self.root).is_absolute() and not local_windows:raise ValueError('Absolute private root required')

    def path(self,relative):
        return self.root+'/'+str(safe_relative(relative))

    def checksum(self,relative):
        value=hashlib.sha256()
        with self.fs.open_input_file(self.path(relative)) as stream:
            while chunk:=stream.read(1024*1024):value.update(chunk)
        return value.hexdigest()

    def write(self,table,parts):
        if self.fs.get_file_info(self.root).type!=afs.FileType.NotFound:raise FileExistsError(self.root)
        table=table.cast(raw_schema(table.column_names),safe=True)
        if '_role_ordinal' in table.column_names:raise ValueError('Reserved ordinal field')
        ordinals=[ordinal for part in parts for ordinal in part['ordinals']]
        if sorted(ordinals)!=list(range(table.num_rows)):raise ValueError('Layout lost or repeated rows')
        self.fs.create_dir(self.root,recursive=True)
        manifest={'version':1,'columns':table.column_names,'rows':table.num_rows,'codec':'none',
                  'month_basis':'UTC; missing/invalid/naive date retained as undated','parts':[]}
        for index,part in enumerate(parts):
            key=part['month']
            if key!='undated':
                try:
                    if datetime.strptime(key,'%Y-%m').strftime('%Y-%m')!=key:raise ValueError
                except ValueError:raise ValueError('Invalid month partition') from None
            relative=f'month={key}/part-{index:06d}.parquet'
            self.fs.create_dir(self.path('month='+key),recursive=True)
            with self.fs.open_output_stream(self.path(relative)) as stream:
                parquet.write_table(table.take(pa.array(part['ordinals'],type=pa.int64())),stream,
                    compression='NONE',use_dictionary=False,row_group_size=2048,write_statistics=True)
            manifest['parts'].append({'path':relative,'month':key,'ordinals':part['ordinals'],
                'bytes':self.fs.get_file_info(self.path(relative)).size,'sha256':self.checksum(relative)})
        with self.fs.open_output_stream(self.path('manifest.json')) as stream:
            stream.write(json.dumps(manifest,ensure_ascii=False,sort_keys=True).encode('utf-8'))
        return manifest

    def manifest(self):
        with self.fs.open_input_file(self.path('manifest.json')) as stream:
            value=json.loads(stream.read())
        if value['version']!=1:raise ValueError('Unknown layout version')
        names=value['columns']
        raw_schema(names)
        if '_role_ordinal' in names:raise ValueError('Reserved ordinal field')
        ordinals=[]
        for part in value['parts']:
            safe_relative(part['path'])
            if not part['path'].endswith('.parquet'):raise ValueError('Unexpected layout file')
            if any(type(index) is not int for index in part['ordinals']):raise ValueError('Invalid ordinal type')
            ordinals.extend(part['ordinals'])
        if sorted(ordinals)!=list(range(value['rows'])):raise ValueError('Manifest lost or repeated rows')
        return value

    def read(self,selected_month=None,columns=None,verify_bytes=False):
        manifest=self.manifest();names=manifest['columns'] if columns is None else list(columns)
        if len(names)!=len(set(names)) or set(names)-set(manifest['columns']):raise ValueError('Invalid projection')
        tables=[];opened=[]
        for part in manifest['parts']:
            if selected_month is not None and part['month']!=selected_month:continue
            if verify_bytes and self.checksum(part['path'])!=part['sha256']:raise ValueError('File checksum mismatch')
            with self.fs.open_input_file(self.path(part['path'])) as stream:
                table=parquet.ParquetFile(stream).read(columns=names,use_threads=False)
            if table.num_rows!=len(part['ordinals']):raise ValueError('Part cardinality differs')
            table=table.select(names).cast(raw_schema(names),safe=True)
            table=table.append_column('_role_ordinal',pa.array(part['ordinals'],type=pa.int64()))
            tables.append(table);opened.append(part['path'])
        if not tables:return pa.Table.from_batches([],schema=raw_schema(names)),{'opened':[],'manifest_parts':len(manifest['parts'])}
        combined=pa.concat_tables(tables)
        ordered=combined.take(pc.sort_indices(combined,sort_keys=[('_role_ordinal','ascending')]))
        return ordered.drop(['_role_ordinal']),{'opened':opened,'manifest_parts':len(manifest['parts'])}
