"""Prototype actual local MapReduce maps dispatching the production NLP kernel.

No YARN/HDFS/cluster claim. Global dedup and event matching stay in the native
owner. Build, Silver and full Runtime gates must pass before performance trials.
"""
import json
from pathlib import Path
import subprocess
import sys

from .flink import FlinkProcessor


class HadoopProcessor(FlinkProcessor):
    engine_name='hadoop'
    engine_mode='local MapReduce map-only job per owner frame; not YARN or HDFS'

    def _run_java(self,root,requests,output,init,partitions):
        destination=root/'hadoop-output'
        command=['java','-Xms256m','-Xmx1536m','--add-opens=java.base/java.lang=ALL-UNNAMED',
                 '--add-opens=java.base/java.util=ALL-UNNAMED','--add-opens=java.base/java.nio=ALL-UNNAMED',
                 '-jar',str(self.jar),str(requests),str(destination),str(init),sys.executable,
                 str(Path(__file__).with_name('row_server.py')),str(partitions)]
        subprocess.run(command,check=True,timeout=1800)
        proof=json.loads((root/'hadoop_job.json').read_text(encoding='utf-8'))
        assert proof['framework']=='local' and proof['filesystem']=='file:///'
        assert proof['map_input_records']==proof['map_output_records']==partitions
        parts=sorted(destination.glob('part-m-*'))
        assert parts, 'No MapReduce output files'
        with output.open('w',encoding='utf-8') as writer:
            for part in parts:
                with part.open(encoding='utf-8') as reader:
                    for line in reader:writer.write(line)
        return proof
