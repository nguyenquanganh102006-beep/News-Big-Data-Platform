import io,json,unittest
from benchmark.roles.processors.row_server import serve


class RowProtocolTests(unittest.TestCase):
    def test_bad_request_and_uninitialized_prepare_do_not_corrupt_framing(self):
        source=io.StringIO('not-json\n'+json.dumps({'id':2,'kind':'prepare','rows':[]})+'\n'+
                           json.dumps({'id':3,'kind':'close'})+'\n'+json.dumps({'id':4,'kind':'unknown'})+'\n')
        output=io.StringIO()
        serve(source,output)
        replies=[json.loads(line) for line in output.getvalue().splitlines()]
        self.assertEqual(len(replies),3)
        self.assertFalse(replies[0]['ok'])
        self.assertEqual(replies[1]['id'],2)
        self.assertFalse(replies[1]['ok'])
        self.assertTrue(replies[2]['ok'])
        self.assertEqual(replies[2]['id'],3)
        self.assertTrue(all(reply['worker_pid']>0 for reply in replies))
