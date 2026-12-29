"""Faults are confined to temporary databases and in-memory storage."""

import errno
import unittest
from unittest.mock import Mock, patch
import requests

from news_platform.storage.medallion import Medallion, WebHDFS
from tests.integration.test_stream import MemoryFiles, article


class RecoveryTests(unittest.TestCase):
    def test_exclude_failed_datanode_on_read(self):
        client = WebHDFS()
        client.redirect_hosts = {"datanode1", "datanode2", "datanode3"}

        def redirect(host):
            return Mock(status_code=307, headers={"Location": f"http://{host}:9864/file"})

        client.session.request = Mock(
            side_effect=[
                redirect("datanode1"),
                requests.ConnectionError("offline"),
                redirect("datanode2"),
                Mock(content=b"ok", is_redirect=False),
            ]
        )
        self.assertEqual(client.read("file"), b"ok")
        retry = client.session.request.call_args_list[2]
        self.assertEqual(retry.kwargs["params"]["excludeDatanodes"], "datanode1:9866")

    def test_manifest_interruption_preserves_invisibility_and_replay(self):
        for fault in (OSError(errno.ENOSPC, "no space"), MemoryError()):
            files = MemoryFiles()
            storage = Medallion(files)
            publish = files.publish

            def fail_manifest(key, payload):
                if key.endswith(".manifest.json"):
                    raise fault
                publish(key, payload)

            params = ("bronze", "2026-06-14", "one", [article()])
            with patch.object(files, "publish", fail_manifest), self.assertRaises(type(fault)):
                storage.publish(*params)
            self.assertEqual(list(storage.manifests("bronze")), [])
            self.assertEqual(len(files.data), 1)
            self.assertEqual(storage.publish(*params), storage.publish(*params))
            ((_, manifest),) = storage.manifests("bronze")
            self.assertEqual(storage.rows(manifest), [article()])
