"""Disposable WebHDFS namespace for one Phase 2 run inside the Phase 1 network."""
from hashlib import sha256
import json
from pathlib import Path
import re
import time
from urllib.parse import urlsplit
from uuid import uuid4

import polars as pl
from polars import read_parquet as local_read
import pyarrow as pa
import pyarrow.orc as orc
import requests

from filters.run import write_parquet_atomic
from scripts.phase1_codec import decode, encode, layout


NN = "http://nn:9870"
TIMEOUT = (1.5, 20)
RETRIES = 2


def silver_bytes(frame):
    # ORC lacks Arrow null and unsigned integers. Keep the A2 schema in the
    # per-run partition index and restore the native Polars types on read.
    # UTC epoch in the original time unit is lossless even without system
    # timezone files on a host. The index retains the time unit and zone.
    casts = {pl.Null: pl.String, pl.UInt32: pl.Int64}
    casts.update({t: pl.Int64 for t in frame.dtypes if isinstance(t, pl.Datetime)})
    physical = frame.with_columns(
        pl.col(k).cast(casts[t]) for k, t in frame.schema.items() if t in casts
    )
    sink = pa.BufferOutputStream()
    orc.write_table(physical.to_arrow(), sink, compression="snappy")
    return sink.getvalue().to_pybytes()


def silver_frame(blob, schema):
    table = orc.ORCFile(pa.BufferReader(blob)).read()
    return pl.from_arrow(table).cast(schema)


class Store:
    def __init__(self, base):
        tag = str(base).removeprefix("/phase2/")
        if not re.fullmatch(r"[a-zA-Z0-9_.-]+", tag):
            raise ValueError("expected run identifier")
        self.base = "/phase2/" + tag + "-" + uuid4().hex
        self.client = requests.Session()
        self.client.trust_env = False
        info = self.client.get(NN + "/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo",
                               timeout=TIMEOUT)
        info.raise_for_status()
        live = json.loads(info.json()["beans"][0]["LiveNodes"])
        self.nodes = {}
        for name, dn in live.items():
            if dn["adminState"] == "In Service":
                for host in (name.split(":")[0], dn["xferaddr"].split(":")[0]):
                    self.nodes[host] = (dn["infoAddr"], dn["xferaddr"])
        if len(set(self.nodes.values())) != 3:
            raise RuntimeError("expected three live DataNodes")
        self.parts, self.hashes, self.written = {}, {}, set()
        self.stats = dict(read_bytes=0, read_files=0, read_rows=0,
                          write_bytes=0, write_files=0, write_rows=0, retries=0)

    def _request(self, method, op, name, **params):
        response = self.client.request(
            method, NN + "/webhdfs/v1" + self.base + "/" + name,
            params={"op": op, "user.name": "hadoop", **params},
            allow_redirects=False, timeout=TIMEOUT)
        response.raise_for_status()
        return response

    def _transfer(self, name, data=None):
        reading = data is None
        method, op = ("GET", "OPEN") if reading else ("PUT", "CREATE")
        params = {} if reading else dict(replication=2, overwrite="true")
        excluded = set()
        for attempt in range(RETRIES + 1):
            target = None
            if excluded:
                params["excludeDatanodes"] = ",".join(sorted(excluded))
            try:
                redirect = self._request(method, op, name, **params)
                if redirect.status_code != 307:
                    raise ValueError("missing WebHDFS redirect")
                dest = urlsplit(redirect.headers["Location"])
                addr, target = self.nodes[dest.hostname]
                result = self.client.request(method, "http://" + addr + dest.path + "?" + dest.query,
                                             data=data, allow_redirects=False, timeout=TIMEOUT)
                result.raise_for_status()
                if result.status_code != (200 if reading else 201):
                    raise ValueError("unexpected DataNode response")
                if reading:
                    if sha256(result.content).digest() != self.hashes[name]:
                        raise ValueError("ORC checksum mismatch")
                    return result.content
                self.hashes[name] = sha256(data).digest()
                return
            except (requests.RequestException, ValueError):
                if attempt == RETRIES:
                    raise
                if target:
                    excluded.add(target)
                self.stats["retries"] += 1
                time.sleep(0.1)

    def _silver(self, path, frame, *, timed):
        branch = path.parent.name
        prefix = f"silver/{branch}/day={path.stem}/"
        keys = []
        if branch == "stream":
            # Restore the exact A2 file order even for out-of-order arrivals.
            frame = frame.with_row_index("_phase2_row").with_columns(
                pl.col("published_at").dt.convert_time_zone("UTC").dt.hour().alias("_phase2_hour"))
            parts = [(f"hour={hour:02}/", f.drop("_phase2_hour"))
                     for (hour,), f in frame.partition_by("_phase2_hour", as_dict=True).items()]
            if not parts:
                parts = [("hour=00/", frame.drop("_phase2_hour"))]
        else:
            parts = [("", frame)]
        for subdir, part in parts:
            name = prefix + subdir + "part-00000.orc"
            blob = silver_bytes(part)
            self._transfer(name, blob)
            keys.append((name, part.schema))
            if timed:
                self.stats["write_bytes"] += len(blob)
                self.stats["write_files"] += 1
                self.stats["write_rows"] += part.height
        self.parts[path] = keys

    def _replicas(self):
        for name in self.hashes:
            blocks = self._request("GET", "GET_BLOCK_LOCATIONS", name).json()["LocatedBlocks"]
            if blocks["isUnderConstruction"] or not blocks["locatedBlocks"] or any(
                    b["isCorrupt"] or len({d["name"] for d in b["locations"]}) != 2
                    for b in blocks["locatedBlocks"]):
                raise ValueError(f"invalid replication for {name}")
        summary = self._request("GET", "GETCONTENTSUMMARY", "").json()["ContentSummary"]
        if summary["fileCount"] != len(self.hashes) or summary["spaceConsumed"] != 2 * summary["length"]:
            raise ValueError("unexpected HDFS file count or storage consumption")
        return dict(files=len(self.hashes), logical_bytes=summary["length"],
                    replicated_bytes=summary["spaceConsumed"])

    def seed(self, settings, bronze_rows):
        if self.hashes:
            raise RuntimeError("use a fresh Store for each run")
        counts = dict(bronze=0, stream=0, batch=0)
        for stem, group in layout(bronze_rows, "day"):
            key = "bronze/" + stem + ".orc"
            self._transfer(key, encode(group, "orc"))
            if decode(self._transfer(key), "orc") != group:
                raise ValueError("Bronze round trip mismatch")
            counts["bronze"] += 1
        for branch in ("stream", "batch"):
            for path in sorted((Path(settings["silver"]) / branch).glob("*.parquet")):
                frame = local_read(path)
                self._silver(path, frame, timed=False)
                self._check(path, frame)
                counts[branch] += len(self.parts[path])
        if not all(counts.values()):
            raise RuntimeError("missing Phase 2 input partitions")
        self.stats["seed"] = dict(**self._replicas(), partitions=counts, retries=self.stats["retries"])
        self.stats["retries"] = 0

    def _read(self, path, *, timed):
        parts = []
        for key, schema in self.parts[path]:
            blob = self._transfer(key)
            frame = silver_frame(blob, schema)
            parts.append(frame)
            if timed:
                self.stats["read_bytes"] += len(blob)
                self.stats["read_files"] += 1
                self.stats["read_rows"] += frame.height
        result = pl.concat(parts)
        if path.parent.name == "stream":
            result = result.sort("_phase2_row").drop("_phase2_row")
        return result

    def _check(self, path, frame):
        result = self._read(path, timed=False)
        if result.schema != frame.schema or not result.equals(frame):
            raise ValueError(f"Silver round trip mismatch for {path.name}")

    def read(self, path):
        return self._read(Path(path), timed=True)

    def write(self, frame, path):
        path = Path(path)
        if path.parent.name != "batch":
            raise ValueError("Batch cannot replace Streaming Silver")
        self._silver(path, frame, timed=True)
        # Native A2 publishing and independent correctness checks consume this mirror.
        write_parquet_atomic(frame, path)
        self.written.add(path)

    def verify(self):
        for path in self.written:
            self._check(path, local_read(path))
        self.stats["verified"] = self._replicas()
        return self.stats["verified"]

    def close(self):
        try:
            self._request("DELETE", "DELETE", "", recursive="true")
        finally:
            self.client.close()
