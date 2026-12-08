"""Private-file RPC for bounded Flink tasks; same production row NLP kernel.

Large partitions never pass through a Java JSON tree. This local bridge is not
a distributed filesystem, a Kafka source, or an engine recovery guarantee.
"""
from contextlib import redirect_stdout
import json
import os
from pathlib import Path
import sys
import time
from uuid import uuid4


def owned_path(root,value):
    path=Path(value)
    if not path.is_absolute() or path.is_symlink() or not path.resolve().is_relative_to(root):
        raise ValueError('File RPC escaped its private frame root')
    return path


def initialize(request):
    import a2.processing as processing
    root=Path(request['io_root']).resolve()
    if root.parent!=Path('/work') or not root.name.startswith('role-flink-'):
        raise ValueError('File RPC requires an owned Flink frame under /work')
    previous=processing.REVIEW
    try:
        processing.REVIEW=Path(request['review_path'])
        assert processing.version()==request['processing_version'],'Worker business version differs'
    finally:processing.REVIEW=previous
    if not isinstance(request['annotations'],dict):raise ValueError('Annotations must be a mapping')
    return dict(root=root,annotations=request['annotations'],review_path=request['review_path'],
                processing_version=request['processing_version'])


def run_partition(rows,config):
    from spark_exec import process_partition
    with redirect_stdout(sys.stderr):
        return list(process_partition(iter(rows),config['annotations'],config['review_path'],config['processing_version']))


def serve(reader,writer):
    config=None
    for line in reader:
        request={};stop=False
        try:
            request=json.loads(line);kind=request.get('kind')
            if kind=='init':
                config=None;config=initialize(request)
                response={'ok':True,'processing_version':config['processing_version']}
            elif kind=='prepare_file':
                if config is None:raise ValueError('Initialize before processing')
                source=owned_path(config['root'],request['input_path'])
                destination=owned_path(config['root'],request['output_path'])
                if destination.exists():raise FileExistsError(destination)
                with source.open(encoding='utf-8') as stream:payload=json.load(stream)
                if payload['id']!=request['id']:raise ValueError('File RPC request ID differs')
                rows=payload['rows']
                if not isinstance(rows,list) or not all(isinstance(row,str) for row in rows):raise ValueError('Expected globally tagged JSON rows')
                started=time.perf_counter();output=run_partition(rows,config)
                if len(output)!=len(rows):raise ValueError('Row kernel changed partition cardinality')
                packet={'ok':True,'id':request['id'],'rows':output,'input_rows':len(rows),'output_rows':len(output),
                        'kernel_seconds':time.perf_counter()-started,'worker_pid':os.getpid()}
                temporary=destination.with_name(destination.name+'.'+uuid4().hex+'.tmp')
                with temporary.open('x',encoding='utf-8') as stream:json.dump(packet,stream,ensure_ascii=False)
                os.replace(temporary,destination)
                response={key:value for key,value in packet.items() if key!='rows'}
                response['output_path']=str(destination)
            elif kind=='close':response={'ok':True};stop=True
            else:raise ValueError('Unknown file RPC request kind')
        except Exception as error:response={'ok':False,'error_type':type(error).__name__,'error':str(error)}
        response.update(id=request.get('id') if isinstance(request,dict) else None,worker_pid=os.getpid())
        writer.write(json.dumps(response,ensure_ascii=False)+'\n');writer.flush()
        if stop:break


if __name__=='__main__':
    root=Path(__file__).resolve().parents[3]
    sys.path[:0]=[str(root/'src'),str(Path(__file__).parent)]
    serve(sys.stdin,sys.stdout)
