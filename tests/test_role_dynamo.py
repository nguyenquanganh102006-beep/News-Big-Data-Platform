from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import Mock
from uuid import uuid4

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "benchmark/roles"))
from serving_dynamo import DuckKV, Dynamo, item, key, stage, publish, validate
from serving_fixture_cases import synthetic_fixture


class DynamoControl(unittest.TestCase):
    def test_cas_and_partial_visibility(self):
        with tempfile.TemporaryDirectory() as folder, duckdb.connect() as db:
            directory = synthetic_fixture(Path(folder))
            control = DuckKV(db)
            old, new = uuid4().hex, uuid4().hex
            stage(control, directory, old)
            pointer = publish(control, directory, "test", old)
            with self.assertRaisesRegex(ValueError, "conflict"):
                stage(control, directory, old)
            partial = uuid4().hex
            stage(control, directory, partial, interrupt=True)
            with self.assertRaisesRegex(ValueError, "Incomplete"):
                publish(control, directory, "test", partial, pointer)
            self.assertEqual(control.get("current", "test"), pointer)
            stage(control, directory, new)
            latest = publish(control, directory, "test", new, pointer)
            with self.assertRaisesRegex(ValueError, "conflict"):
                publish(control, directory, "test", old, pointer)
            self.assertEqual(control.get("current", "test"), latest)
            db.execute("UPDATE kv SET payload='[]' WHERE pk=?", [old])
            with self.assertRaisesRegex(ValueError, "Incorrect"):
                validate(control, directory, old)

    def test_page_cursor_and_retry(self):
        client = Mock()
        table = "role_p3_" + uuid4().hex
        adapter = Dynamo(client, table)
        cursor = key("gen", "a")
        client.query.side_effect = [{"Items": [item("gen", "a", "1")], "LastEvaluatedKey": cursor},
                                    {"Items": [item("gen", "b", "2")]}]
        self.assertEqual(list(adapter.read("gen")), [("a", "1"), ("b", "2")])
        self.assertEqual(client.query.call_args.kwargs["ExclusiveStartKey"], cursor)
        self.assertTrue(client.query.call_args.kwargs["ConsistentRead"])
        retry = {table: [{"PutRequest": {"Item": item("gen", "0", "0")}}]}
        client.batch_write_item.side_effect = [{"UnprocessedItems": retry}, {}, {}]
        adapter.write("gen", [(str(i), str(i)) for i in range(26)])
        calls = client.batch_write_item.call_args_list
        self.assertEqual([len(c.kwargs["RequestItems"][table]) for c in calls], [25, 1, 1])
        self.assertEqual(calls[1].kwargs["RequestItems"], retry)
        self.assertEqual(adapter.retries, 1)

    def test_reject_foreign_table(self):
        with self.assertRaises(ValueError):
            Dynamo(Mock(), "production")
