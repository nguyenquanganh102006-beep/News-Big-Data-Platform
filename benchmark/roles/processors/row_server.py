"""JSON-lines child process for Java processor candidates' Python row kernel.

The parent must apply production GLOBAL dedup before sending partitions. This
bridge does not implement Flink/Storm/Kafka Streams itself and is not benchmark
evidence for those engines. Matching remains in the common owner.
"""
from contextlib import redirect_stdout
import json
import os
from pathlib import Path
import sys
import time


def serve(reader,writer):
    config=None
    for line in reader:
        request={}
        stop=False
        try:
            request=json.loads(line)
            kind=request.get('kind')
            if kind=='init':
                config=None
                import a2.processing as processing
                previous=processing.REVIEW
                try:
                    processing.REVIEW=Path(request['review_path'])
                    assert processing.version()==request['processing_version'], 'Worker business version differs'
                finally:
                    processing.REVIEW=previous
                assert isinstance(request['annotations'],dict), 'Annotations must be a mapping'
                config={key:request[key] for key in ('review_path','processing_version','annotations')}
                response={'ok':True,'processing_version':config['processing_version']}
            elif kind=='prepare':
                if config is None:
                    raise ValueError('Initialize the worker before processing')
                rows=request['rows']
                if not isinstance(rows,list) or not all(isinstance(row,str) for row in rows):
                    raise ValueError('rows must be JSON-encoded globally tagged records')
                from spark_exec import process_partition
                started=time.perf_counter()
                with redirect_stdout(sys.stderr):
                    output=list(process_partition(iter(rows),config['annotations'],
                                config['review_path'],config['processing_version']))
                if len(output)!=len(rows):
                    raise ValueError('Row kernel did not preserve partition cardinality')
                response={'ok':True,'rows':output,'input_rows':len(rows),'output_rows':len(output),
                          'kernel_seconds':time.perf_counter()-started}
            elif kind=='close':
                response={'ok':True}
                stop=True
            else:
                raise ValueError('Unknown request kind')
        except Exception as error:
            response={'ok':False,'error_type':type(error).__name__,'error':str(error)}
        response['id']=request.get('id') if isinstance(request,dict) else None
        response['worker_pid']=os.getpid()
        writer.write(json.dumps(response,ensure_ascii=False)+'\n')
        writer.flush()
        if stop:
            break


if __name__=='__main__':
    root=Path(__file__).resolve().parents[3]
    sys.path[:0]=[str(root/'src'),str(Path(__file__).parent)]
    serve(sys.stdin,sys.stdout)
