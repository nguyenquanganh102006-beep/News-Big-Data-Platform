"""Scope benchmark identity to the actual broker plus common measurement code."""
from hashlib import sha256
from pathlib import Path

from .plans import digest

HERE = Path(__file__).resolve().parent
ADAPTER = {"kafka":"kafka", "redpanda":"kafka", "rabbitmq":"rabbitmq_streams", "redis":"redis_streams"}


def compose_scope(doc, broker):
    # Resolved YAML merges include the common broker entrypoint and healthcheck.
    return {"services": {k:doc["services"][k] for k in ("client",broker)},
            "networks":doc["networks"], "name":doc["name"],
            "volumes":{k:doc["volumes"][k] for k in ("meter",broker)}}


def scope(broker, root=HERE):
    import yaml  # host only
    doc = yaml.safe_load((root/"docker-compose.yml").read_text(encoding="utf8"))
    files = [p for p in root.glob("*.py") if p.name not in
             {"chain.py","report.py","integration.py","reuse.py","compat.py"}]
    if ADAPTER[broker]=="kafka":
        files.append(root/"compat.py")
    files += [root/"adapters"/(ADAPTER[broker]+".py"),root/"Dockerfile",root/"requirements.txt"]
    code = {p.relative_to(root).as_posix():sha256(p.read_bytes().replace(b"\r\n",b"\n")).hexdigest()
            for p in files}
    return digest(["scope-v2", broker, code, compose_scope(doc,broker)])


def signature(hardware, code, versions, hashes, deployment, profile):
    machine = {k:hardware[k] for k in ("host","host_cpu","host_ram","engine_cpu","engine_ram","cgroup")}
    return digest([machine,code,versions,hashes,deployment["image_id"],deployment["client_image_id"],profile])
