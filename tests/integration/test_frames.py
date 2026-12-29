"""Framed requests, bounded waves and ordered commit regression."""

from concurrent.futures import ThreadPoolExecutor
from struct import pack
from threading import Barrier
from unittest import TestCase
from unittest.mock import Mock

from news_platform.storage.medallion import json_bytes
from news_platform.streaming.worker import StreamProcessor, frames, InvalidArticle
from tests.integration.test_stream import article, message


class FrameTests(TestCase):
    def test_wire_bytes_and_limits(self):
        payload = b'{"z": 2, "a": 1}'
        record = pack(">IB", len(payload), 1) + payload
        empty = pack(">IB", 0, 0)
        self.assertEqual(frames(record + empty), [(payload, True), (b"", False)])
        self.assertEqual(len(frames(empty * 64)), 64)
        for data in (b"", record[:-1], record + b"x", pack(">IB", 0, 2), empty * 65):
            with self.assertRaises(ValueError):
                frames(data)

    def test_independent_overlap_key_order_and_quarantine(self):
        rows = [
            json_bytes(message(article(link=f"https://vnexpress.net/a-{i}.html"), n))
            for n, i in enumerate((123, 456, 123))
        ]
        barrier = Barrier(2)
        completed = []

        def prepare(body):
            if body in rows[:2]:
                barrier.wait(5)
            elif body == rows[2]:
                self.assertEqual(completed[:2], rows[:2])
            else:
                raise InvalidArticle("Malformed")
            return body

        def commit(body, *, late, prepared):
            self.assertEqual(body, prepared)
            self.assertEqual(late, body == rows[2])
            completed.append(body)

        processor = Mock(prefetch=prepare, commit=commit)
        with ThreadPoolExecutor(max_workers=2) as processor.pool:
            StreamProcessor.dispatch(
                processor,
                [(x, x == rows[2]) for x in rows + [b"x"]],
                lambda x, err: completed.append(x),
            )
        self.assertEqual(completed, rows + [b"x"])

    def test_failure_prevents_later_commits(self):
        processor = Mock()
        processor.commit.side_effect = ConnectionError("interrupted")
        with ThreadPoolExecutor(max_workers=2) as processor.pool:
            with self.assertRaises(ConnectionError):
                StreamProcessor.dispatch(processor, [(b"a", False), (b"b", True)], self.fail)
        processor.commit.assert_called_once()
