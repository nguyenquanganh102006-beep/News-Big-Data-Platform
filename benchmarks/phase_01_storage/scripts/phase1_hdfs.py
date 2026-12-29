"""WebHDFS adapter only for the disposable a2phase1 Compose cluster."""
import json
from pathlib import Path
import subprocess
import time
from urllib.parse import urlsplit
from uuid import uuid4

import docker
import requests

from scripts.phase1_codec import decode
from scripts.phase02_metrics import digest

COMPOSE = Path(__file__).resolve().parents[1]/"infra/phase1/compose.yaml"
NN = "http://127.0.0.1:19870"
clock = time.perf_counter


def wait_until(check, timeout=120):
    start = clock()
    while clock()-start < timeout:
        try:
            if check():
                return clock()-start
        except (requests.RequestException, KeyError, IndexError):
            pass
        time.sleep(0.5)
    raise TimeoutError("HDFS did not reach required state")


def live():
    r = requests.get(NN+"/jmx?qry=Hadoop:service=NameNode,name=FSNamesystemState", timeout=5)
    r.raise_for_status()
    return r.json()["beans"][0]["NumLiveDataNodes"]


def ensure(nodes):
    subprocess.run(["docker","compose","-p","a2phase1","-f",str(COMPOSE),
                    "up","-d","--scale",f"dn={nodes}"], check=True)
    wait_until(lambda: live()==nodes)


class HDFS:
    def __init__(self, nodes, rf):
        self.http = requests.Session()
        self.http.trust_env = False
        self.docker = docker.from_env(timeout=60)
        self.cluster = self.docker.containers.list(filters={"label":"com.docker.compose.project=a2phase1"})
        self.dns = sorted([c for c in self.cluster if c.labels.get("com.docker.compose.service")=="dn"],
                          key=lambda c:c.name)
        if len(self.dns)!=nodes or live()!=nodes:
            raise RuntimeError("wrong DataNode count")
        self.rf = rf
        self.base = "/phase1/"+uuid4().hex
        self.map_ports()
        self.request("MKDIRS", "", method="PUT")

    def map_ports(self):
        self.ports = {}
        for c in self.dns:
            c.reload()
            port = c.ports["9864/tcp"][0]["HostPort"]
            for name in (c.name, c.attrs["Config"]["Hostname"],
                         *(net["IPAddress"] for net in c.attrs["NetworkSettings"]["Networks"].values())):
                self.ports[name] = port

    def request(self, op, key, method="GET", payload=None, **params):
        url = NN+"/webhdfs/v1"+self.base+("/"+key if key else "")
        r = self.http.request(method, url, params={"op":op, "user.name":"hadoop", **params},
                              allow_redirects=False, timeout=40)
        if r.status_code==307:
            target = urlsplit(r.headers["Location"])
            url = "http://127.0.0.1:"+self.ports[target.hostname]+target.path+"?"+target.query
            r = self.http.request(method, url, data=payload, timeout=60, allow_redirects=False)
        r.raise_for_status()
        return r

    def write(self, key, data):
        self.request("CREATE",key,method="PUT",payload=data,replication=self.rf,overwrite="false")

    def read(self, key, size=None):
        return self.request("OPEN",key,**({"length":size} if size else {})).content

    def files(self, folder=""):
        items = self.request("LISTSTATUS",folder).json()["FileStatuses"]["FileStatus"]
        result = []
        for item in items:
            path = (folder+"/" if folder else "")+item["pathSuffix"]
            if item["type"]=="DIRECTORY":
                result.extend(self.files(path))
            else:
                result.append(path)
        return sorted(result)

    def resources(self):
        result = dict(cluster_cpu_s=0,cluster_rx=0,cluster_tx=0,cluster_disk_read=0,
                      cluster_disk_write=0,cluster_memory=0)
        for c in self.cluster:
            st = self.docker.api.stats(c.id,stream=False,one_shot=True)
            result["cluster_cpu_s"] += st["cpu_stats"]["cpu_usage"]["total_usage"]/1e9
            result["cluster_memory"] += st["memory_stats"]["usage"]
            for nic in st.get("networks",{}).values():
                result["cluster_rx"] += nic["rx_bytes"]
                result["cluster_tx"] += nic["tx_bytes"]
            for v in st["blkio_stats"].get("io_service_bytes_recursive") or []:
                op = v["op"].lower()
                if op in ("read","write"):
                    result["cluster_disk_"+op] += v["value"]
        return result

    def locations(self, key):
        blocks = self.request("GET_BLOCK_LOCATIONS", key).json()["LocatedBlocks"]["locatedBlocks"]
        return [len(b["locations"]) for b in blocks]

    def copies(self):
        return [n for key in self.names for n in self.locations(key)]

    def replication(self, sizes):
        self.names = sorted(sizes)
        wait_until(lambda: self.copies()==[self.rf]*len(self.names))
        summary = self.request("GETCONTENTSUMMARY","").json()["ContentSummary"]
        if summary["length"]!=sum(sizes.values()) or summary["spaceConsumed"]!=summary["length"]*self.rf:
            raise ValueError("replica bytes mismatch")
        return dict(allocated_bytes=summary["spaceConsumed"], replicas=self.copies())

    def readable(self, expected, fmt):
        rows = []
        for name in self.names:
            try:
                rows.extend(decode(self.read(name),fmt))
            except (requests.RequestException, KeyError):
                continue
        return len(rows),digest(rows)==expected

    def fault(self, expected, fmt):
        # Target the DN storing the first file, so even RF1 loses some coverage.
        host = urlsplit(self.request_location(self.names[0])).hostname
        victim = next(c for c in self.dns if self.ports[host]==c.ports["9864/tcp"][0]["HostPort"])
        result = {"victim": victim.name}
        try:
            victim.stop(timeout=8)
            result["detect_s"] = wait_until(lambda: live()==len(self.dns)-1)
            t = clock()
            result["copies_down"] = self.copies()
            result["rows_down"], result["intact_down"] = self.readable(expected, fmt)
            result["degraded_read_s"] = clock()-t
        finally:
            t = clock()
            victim.start()
            wait_until(lambda: live()==len(self.dns))
            self.map_ports()
        result["restart_s"] = clock()-t
        wait_until(lambda: all(n>=self.rf for n in self.copies()))
        result["replication_restored_s"] = clock()-t
        rows, valid = self.readable(expected, fmt)
        result.update(recovery_s=clock()-t, rows_restored=rows, intact_restored=valid)
        if not valid:
            raise ValueError("recovery corruption")
        return result

    def request_location(self, key):
        url = NN+"/webhdfs/v1"+self.base+"/"+key
        response = self.http.get(url, params={"op":"OPEN","user.name":"hadoop"},
                                 allow_redirects=False, timeout=10)
        return response.headers["Location"]

    def close(self):
        self.request("DELETE","",method="DELETE",recursive="true")
        self.http.close()
        self.docker.close()
