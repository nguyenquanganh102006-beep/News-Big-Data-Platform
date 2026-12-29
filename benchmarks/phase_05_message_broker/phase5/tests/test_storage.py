import unittest
from unittest.mock import Mock, patch

from phase5 import launch


@patch.object(launch.time, "sleep")
@patch.object(launch, "_broker")
class StorageTests(unittest.TestCase):
    env = {"PHASE5_BROKER": "kafka"}
    path = launch.PATHS["kafka"]
    total = b"42\t" + path.encode() + b"\n"

    def probe(self, broker, *responses):
        self.guard = Mock()
        broker.return_value.status = "running"
        broker.return_value.exec_run.side_effect = responses
        return launch._storage_bytes("client", self.env, "id", self.guard)

    def test_clean(self, broker, sleep):
        self.assertEqual(self.probe(broker, (0, (self.total, None))), 42*1024)
        broker.return_value.exec_run.assert_called_once_with(["du", "-sk", self.path], demux=True)
        sleep.assert_not_called()

    def test_partial_then_clean(self, broker, sleep):
        self.assertEqual(self.probe(broker, (1, (b"12", b"file disappeared")),
                                    (0, (self.total, None))), 42*1024)
        self.assertEqual(self.guard.call_count, 2)
        sleep.assert_called_once_with(.1)

    def test_invalid(self, broker, sleep):
        with self.assertRaisesRegex(RuntimeError, "6 attempts"):
            self.probe(broker, *([(0, (b"42\t/wrong\n", None)),
                                  (0, (self.total, b"warning")), (1, None)] * 2))

    def test_permission(self, broker, sleep):
        with self.assertRaisesRegex(RuntimeError, "Cannot measure"):
            self.probe(broker, (1, (self.total, b"Permission denied")))
        sleep.assert_not_called()

    def test_identity(self, broker, sleep):
        broker.side_effect = [broker.return_value, RuntimeError("changed")]
        with self.assertRaisesRegex(RuntimeError, "changed"):
            self.probe(broker, (1, (None, b"file disappeared")))
        broker.assert_called_with("client", self.env, "id")
