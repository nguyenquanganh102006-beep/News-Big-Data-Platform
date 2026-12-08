"""File RPC framing/bounds tests with a mock kernel, not an SDK/NLP claim."""
import io,json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from benchmark.roles.processors import row_file_server as rpc


class FileRPC(unittest.TestCase):
    def exchange(self,root,message,rows=None):
        config={'root':root,'processing_version':'fixture','review_path':'fixture','annotations':{}}
        source=io.StringIO(json.dumps({'id':'init','kind':'init'})+'\n'+json.dumps(message)+'\n'+json.dumps({'id':'close','kind':'close'})+'\n')
        output=io.StringIO()
        with patch.object(rpc,'initialize',return_value=config),patch.object(rpc,'run_partition',side_effect=lambda values,cfg:list(values) if rows is None else rows):
            rpc.serve(source,output)
        return [json.loads(line) for line in output.getvalue().split('\n') if line]

    def test_large_payload_stays_in_file_and_preserves_unicode(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory).resolve();source=root/'request.json';output=root/'result.json'
            payload=json.dumps({'content':'a\u2029b'+'x'*100000},ensure_ascii=False)
            source.write_text(json.dumps({'id':0,'rows':[payload]},ensure_ascii=False),encoding='utf-8')
            replies=self.exchange(root,{'kind':'prepare_file','id':0,'input_path':str(source),'output_path':str(output)})
            self.assertTrue(replies[1]['ok']);self.assertNotIn('rows',replies[1])
            self.assertEqual(json.loads(output.read_text(encoding='utf-8'))['rows'],[payload])
            self.assertLess(len(json.dumps(replies[1])),1000)

    def test_path_escape_and_changed_cardinality_fail_without_output(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory).resolve();source=root/'request.json';output=root/'result.json'
            source.write_text(json.dumps({'id':0,'rows':['fixture']}))
            message={'kind':'prepare_file','id':0,'input_path':str(source),'output_path':str(output)}
            self.assertFalse(self.exchange(root,message,rows=[])[1]['ok']);self.assertFalse(output.exists())
            message['output_path']=str(root.parent/'outside-file-rpc.json')
            self.assertFalse(self.exchange(root,message)[1]['ok'])

    def test_mismatched_request_id_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory).resolve();source=root/'request.json';output=root/'result.json'
            source.write_text(json.dumps({'id':1,'rows':[]}))
            reply=self.exchange(root,{'kind':'prepare_file','id':0,'input_path':str(source),'output_path':str(output)})
            self.assertFalse(reply[1]['ok']);self.assertFalse(output.exists())


if __name__=='__main__':unittest.main()
