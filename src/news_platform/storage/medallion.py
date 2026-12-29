"""Immutable ORC shards on WebHDFS, published through a manifest rename."""

from hashlib import sha256
from io import BytesIO
import json
import os
from pathlib import PurePosixPath
import posixpath
from urllib.parse import quote, urlsplit
from uuid import uuid4

import requests
from news_platform.common.telemetry import stage


def digest(data):
    return sha256(data).hexdigest()


def json_bytes(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode(
        "utf-8"
    )


class WebHDFS:
    def __init__(self, endpoint=None, root=None, user=None, replication=None):
        url = urlsplit(endpoint or os.environ.get("PHASE7_WEBHDFS", "http://namenode:9870"))
        if url.scheme not in ("http", "https") or not url.hostname or url.path not in ("", "/"):
            raise ValueError("WebHDFS endpoint must identify a NameNode")
        self.endpoint = url.geturl().rstrip("/")
        self.root = (root or os.environ.get("PHASE7_HDFS_ROOT", "/phase7")).rstrip("/")
        self.user = user or os.environ.get("PHASE7_HDFS_USER", "root")
        self.replication = replication or int(os.environ.get("PHASE7_HDFS_REPLICATION", "2"))
        self.session = requests.Session()
        self.session.trust_env = False
        self.redirect_hosts = set(
            os.environ.get("PHASE7_DATANODE_HOSTS", "datanode1,datanode2,datanode3").split(",")
        )

    def absolute(self, key):
        if not self.root.startswith("/") or any(x in (".", "..") for x in self.root.split("/")):
            raise ValueError("Invalid HDFS root")
        if key.startswith("/") or any(x in (".", "..") for x in PurePosixPath(key).parts):
            raise ValueError("Invalid HDFS relative key")
        return self.root + ("/" + key if key else "")

    def _request(self, method, operation, key, data=None, **params):
        response = self.session.request(
            method,
            self.endpoint + "/webhdfs/v1" + quote(self.absolute(key), safe="/"),
            params={"op": operation, "user.name": self.user, **params},
            timeout=(5, 30),
            allow_redirects=False,
        )
        if response.status_code == 307:
            location = response.headers.get("Location", "")
            target = urlsplit(location)
            if target.scheme not in ("http", "https") or target.hostname not in self.redirect_hosts:
                raise RuntimeError("Unexpected WebHDFS DataNode redirect")
            response.close()
            try:
                response = self.session.request(
                    method,
                    location,
                    data=data,
                    timeout=(5, 120),
                    allow_redirects=False,
                )
                response.raise_for_status()
            except requests.RequestException as exc:
                # OPEN is safe to repeat. CREATE uses an unpublished staging
                # key and can be retried only if the connection never opened.
                retryable = operation == "OPEN" or (
                    operation == "CREATE" and isinstance(exc, requests.ConnectTimeout)
                )
                if not retryable or (exc.response is not None and exc.response.status_code < 500):
                    raise
                excluded = set(filter(None, params.get("excludeDatanodes", "").split(",")))
                address = target.hostname + ":9866"  # HDFS transfer port in this Compose cluster
                if address in excluded or len(excluded) + 1 >= len(self.redirect_hosts):
                    raise
                params["excludeDatanodes"] = ",".join(sorted(excluded | {address}))
                return self._request(method, operation, key, data, **params)
        response.raise_for_status()
        if response.is_redirect:
            raise RuntimeError("Unexpected nested WebHDFS redirect")
        return response

    def mkdir(self, key):
        if not self._request("PUT", "MKDIRS", key).json()["boolean"]:
            raise RuntimeError(f"Cannot create HDFS directory {key}")

    def read(self, key):
        return self._request("GET", "OPEN", key).content

    def _ls(self, folder):
        try:
            return self._request("GET", "LISTSTATUS", folder).json()["FileStatuses"]["FileStatus"]
        except requests.HTTPError as error:
            if error.response.status_code != 404:
                raise
            return []

    def files(self, folder):
        for entry in sorted(self._ls(folder), key=lambda row: row["pathSuffix"]):
            key = posixpath.join(folder, entry["pathSuffix"])
            if entry["type"] == "DIRECTORY":
                yield from self.files(key)
            elif entry["type"] == "FILE":
                yield key

    def publish(self, key, data):
        """Retry the same immutable key without overwriting a committed file."""
        try:
            existing = self.read(key)
        except requests.HTTPError as error:
            if error.response.status_code != 404:
                raise
        else:
            if existing != data:
                raise ValueError(f"Immutable HDFS file changed: {key}")
            return
        parent = posixpath.dirname(key)
        temp = posixpath.join(parent, ".staging-" + uuid4().hex)
        self.mkdir(parent)
        try:
            self._request(
                "PUT", "CREATE", temp, data=data, overwrite="false", replication=self.replication
            )
            result = self._request("PUT", "RENAME", temp, destination=self.absolute(key))
            if not result.json()["boolean"] and self.read(key) != data:
                raise ValueError(f"Conflicting HDFS publication: {key}")
        finally:
            try:
                self._request("DELETE", "DELETE", temp, recursive="false")
            except requests.RequestException:
                # A staging file is invisible to all manifest readers.
                pass


class Medallion:
    def __init__(self, hdfs=None):
        self.hdfs = hdfs or WebHDFS()

    def publish(self, layer, partition, observation, rows):
        """Publish a list of JSON-compatible rows as an ORC shard."""
        from news_platform.storage.orc_v2 import encode

        if layer not in ("bronze", "silver/stream", "silver/batch", "gold"):
            raise ValueError("Unknown Medallion layer")
        if not rows:
            raise ValueError("An ORC shard cannot be empty")
        prefix = layer.replace("/", "_")
        with stage(prefix + "_orc_encode") as metrics:
            data = encode(layer, rows)
            metrics.update(rows=len(rows), bytes=len(data))
        stem = f"{layer}/{partition}/{digest(('v2:' + observation).encode())}"
        shard = stem + ".orc"
        manifest = {
            "schema_version": 2,
            "layer": layer,
            "rows": len(rows),
            "observation": observation,
            "path": shard,
            "sha256": digest(data),
            "format": "orc+snappy",
        }
        with stage(prefix + "_orc_publish"):
            self.hdfs.publish(shard, data)
        with stage(prefix + "_manifest_publish"):
            self.hdfs.publish(stem + ".manifest.json", json_bytes(manifest))
        return stem + ".manifest.json"

    def manifests(self, layer, partition=None):
        folder = layer if partition is None else f"{layer}/{partition}"
        for key in self.hdfs.files(folder):
            if key.endswith(".manifest.json"):
                manifest = json.loads(self.hdfs.read(key))
                if (
                    manifest["schema_version"] not in (1, 2)
                    or (manifest["schema_version"] == 2 and manifest["layer"] != layer)
                    or manifest["format"] != "orc+snappy"
                    or manifest["path"] != key.removesuffix(".manifest.json") + ".orc"
                ):
                    raise ValueError(f"Invalid Medallion manifest: {key}")
                yield key, manifest

    def rows(self, manifest):
        from pyarrow import orc

        data = self.hdfs.read(manifest["path"])
        if digest(data) != manifest["sha256"]:
            raise ValueError("Shard checksum does not match its manifest")
        if manifest["schema_version"] == 2:
            from news_platform.storage.orc_v2 import decode

            rows = decode(manifest["layer"], data)
        elif manifest["schema_version"] == 1:
            values = orc.ORCFile(BytesIO(data)).read(columns=["row_json"]).column(0).to_pylist()
            rows = [json.loads(value) for value in values]
        else:
            raise ValueError("Unsupported ORC schema")
        if len(rows) != manifest["rows"]:
            raise ValueError("Shard row count does not match its manifest")
        return rows


def silver_member(rows, key):
    found = [row for row in rows if row["article_key"] == key]
    if len(found) != 1:
        raise ValueError("Expected exactly one version of the key per Silver shard")
    return found[0]
