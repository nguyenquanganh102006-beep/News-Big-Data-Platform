"""Flink bounded DataStream jobs with real Python subprocess NLP in map tasks.

Prototype only until compiled and gated. A local job is launched per owner
frame; its startup/IPC costs are included in _execute. This does not claim a
persistent Flink Kafka job, distributed matching, or native checkpoint recovery.
"""
import hashlib,json,os,subprocess,sys,tempfile,time
from pathlib import Path
from .partition import PartitionProcessor


class FlinkProcessor(PartitionProcessor):
    engine_name='flink'
    engine_mode='bounded DataStream job per owner frame'
    def __init__(self,partitions=2,jar=None,work_root='/work'):
        started=time.perf_counter()
        super().__init__(partitions)
        self.jar=Path(jar or os.environ.get('ROLE_'+self.engine_name.upper()+'_JAR',
                    '/project/data_artifacts/architecture_benchmark/tools/'+self.engine_name+'-row-processor.jar')).resolve()
        if not self.jar.is_file():raise FileNotFoundError('Build/pin the '+self.engine_name+' adapter jar before running this candidate')
        self.work_root=work_root
        self.startup_seconds=0
        self.engine_jobs=[]
        self.jar_sha256=hashlib.sha256(self.jar.read_bytes()).hexdigest()
        self.startup_seconds=time.perf_counter()-started

    def _execute(self,encoded,annotations,review_path,stamp,partitions):
        with tempfile.TemporaryDirectory(prefix='role-'+self.engine_name+'-',dir=self.work_root) as temporary:
            root=Path(temporary);requests=root/'input.jsonl';output=root/'output.jsonl';init=root/'init.json'
            init.write_text(json.dumps({'id':'init','kind':'init','annotations':annotations,
                            'review_path':review_path,'processing_version':stamp},ensure_ascii=False),encoding='utf-8')
            with requests.open('w',encoding='utf-8') as stream:
                for index in range(partitions):
                    rows=encoded[index*len(encoded)//partitions:(index+1)*len(encoded)//partitions]
                    stream.write(json.dumps({'id':index,'rows':rows},ensure_ascii=False)+'\n')
            started=time.perf_counter()
            engine_proof=self._run_java(root,requests,output,init,partitions)
            rows=[];seen=set();worker_pids=set()
            # JSONL uses physical LF records. str.splitlines() also splits legal
            # U+0085/U+2028/U+2029 inside JSON strings from article bodies.
            with output.open(encoding='utf-8') as stream:
                for line in stream:
                    response=json.loads(line)
                    if response['id'] in seen or not response['ok']:raise ValueError('Repeated/failed '+self.engine_name+' partition')
                    seen.add(response['id']);rows.extend(response['rows'])
                    worker_pids.add(response['worker_pid'])
            if seen!=set(range(partitions)):raise ValueError(self.engine_name+' did not return every partition')
            self.engine_jobs.append({'rows':len(encoded),'partitions':partitions,'jar_sha256':self.jar_sha256,
                                     'python_worker_pids':sorted(worker_pids),
                                     'job_seconds':time.perf_counter()-started,'mode':self.engine_mode,
                                     'engine_proof':engine_proof})
            return rows

    def _run_java(self,root,requests,output,init,partitions):
        command=['java','-Xms256m','-Xmx1536m','--add-opens=java.base/java.lang=ALL-UNNAMED',
                 '--add-opens=java.base/java.util=ALL-UNNAMED','--add-opens=java.base/java.nio=ALL-UNNAMED',
                 '-jar',str(self.jar),str(requests),str(output),str(init),sys.executable,
                 str(Path(__file__).with_name('row_server.py')),str(partitions)]
        subprocess.run(command,check=True,timeout=1800)
        return {}

    def close(self):pass
