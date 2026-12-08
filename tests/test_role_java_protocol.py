"""Protocol error handling only: this deliberately does not execute a JVM."""
import json
import tempfile
import unittest
from pathlib import Path

from benchmark.roles.processors.flink import FlinkProcessor


class ProtocolFixture(FlinkProcessor):
    def __init__(self, root, responses):
        jar = root/'fake-test-only.jar'
        jar.write_bytes(b'protocol test fixture, not a compiled engine')
        super().__init__(jar=jar, work_root=str(root))
        self.responses = responses

    def _run_java(self, root, requests, output, init, partitions):
        with requests.open(encoding='utf-8') as stream:self.requests = [json.loads(line) for line in stream]
        output.write_text(''.join(json.dumps(row,ensure_ascii=False)+'\n' for row in self.responses), encoding='utf-8')
        return {'scope': 'mock protocol only'}


class JavaProtocolTests(unittest.TestCase):
    def response(self, index, rows):
        return {'id': index, 'ok': True, 'worker_pid': index+100, 'rows': rows}

    def test_reordered_results_preserve_all_partitions_and_engine_evidence(self):
        with tempfile.TemporaryDirectory() as directory:
            processor = ProtocolFixture(Path(directory), [self.response(1, ['b']), self.response(0, ['a'])])
            rows = processor._execute(['a', 'b'], {}, '/fixture-review', 'fixture-version', 2)
            self.assertEqual(sorted(rows), ['a', 'b'])
            self.assertEqual(processor.requests, [{'id': 0, 'rows': ['a']}, {'id': 1, 'rows': ['b']}])
            self.assertEqual(processor.engine_jobs[0]['python_worker_pids'], [100, 101])
            self.assertEqual(processor.engine_jobs[0]['engine_proof']['scope'], 'mock protocol only')

    def test_repeated_partition_cannot_replace_missing_partition(self):
        with tempfile.TemporaryDirectory() as directory:
            processor = ProtocolFixture(Path(directory), [self.response(0, ['a']), self.response(0, ['b'])])
            with self.assertRaisesRegex(ValueError, 'Repeated'):
                processor._execute(['a', 'b'], {}, '/fixture-review', 'fixture-version', 2)

    def test_missing_partition_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            processor = ProtocolFixture(Path(directory), [self.response(0, ['a'])])
            with self.assertRaisesRegex(ValueError, 'every partition'):
                processor._execute(['a', 'b'], {}, '/fixture-review', 'fixture-version', 2)

    def test_kernel_failure_is_not_a_successful_empty_partition(self):
        with tempfile.TemporaryDirectory() as directory:
            processor = ProtocolFixture(Path(directory), [{'id': 0, 'ok': False, 'error': 'kernel failed'}])
            with self.assertRaisesRegex(ValueError, 'failed'):
                processor._execute(['a'], {}, '/fixture-review', 'fixture-version', 1)

    def test_unicode_paragraph_and_line_separators_do_not_split_json_records(self):
        with tempfile.TemporaryDirectory() as directory:
            payload=json.dumps({'content':'first\u0085second\u2028third\u2029last'},ensure_ascii=False)
            processor=ProtocolFixture(Path(directory),[self.response(0,[payload])])
            rows=processor._execute([payload],{},'/fixture-review','fixture-version',1)
            self.assertEqual(rows,[payload])
            self.assertEqual(processor.requests,[{'id':0,'rows':[payload]}])


if __name__ == '__main__':
    unittest.main()
