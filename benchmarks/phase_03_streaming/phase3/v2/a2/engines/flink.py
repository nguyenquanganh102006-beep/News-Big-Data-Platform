"""Batched loopback bridge from parallel Flink operators to a durable Python inbox."""
from http.server import BaseHTTPRequestHandler, HTTPServer
import os
from pathlib import Path
import struct
import subprocess


def unpack(raw, limit):
    records, pos = [], 0
    while pos < len(raw):
        size, = struct.unpack_from(">I", raw, pos)
        pos += 4
        if size < 12 or pos + size > len(raw) or len(records) >= limit:
            raise ValueError("invalid Flink batch")
        partition, offset = struct.unpack_from(">iq", raw, pos)
        records.append((partition, offset, raw[pos+12:pos+size]))
        pos += size
    if not records:
        raise ValueError("empty Flink batch")
    return records


def run(topic, group, checkpoint, config, submit, ready):
    workers = int(config["workers"])
    batch = int(config["batch"])
    delay = max(1, round(1000 * float(config["trigger"])))
    errors, active = [], set()
    batches = rows = 0

    class Writer(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            nonlocal batches, rows
            try:
                if self.path.startswith("/ready/"):
                    active.add(int(self.path.split("/")[-1]))
                    if len(active) == workers:
                        ready()
                elif self.path == "/submit":
                    size = int(self.headers["Content-Length"])
                    raw = self.rfile.read(size)
                    if len(raw) != size:
                        raise EOFError("incomplete Flink frame")
                    items = unpack(raw, batch)
                    submit(items)
                    rows += len(items)
                    batches += 1
                    if batches == 1 or batches % 100 == 0:
                        print("Flink inbox batches", batches, "records", rows)
                else:
                    raise ValueError("unknown Flink callback")
            except Exception as exc:
                errors.append(exc)
                self.send_error(500)
                return
            self.send_response(204)
            self.end_headers()

    class Inbox(HTTPServer):
        request_queue_size = 16

    path = Path(checkpoint).resolve()
    path.mkdir(parents=True, exist_ok=True)
    latest = max(path.glob("*/chk-*/_metadata"), key=lambda p: p.stat().st_mtime_ns, default=None)
    restore = latest.as_uri() if latest else ""
    print("Flink checkpoint restore", restore or "fresh")
    # One owner acknowledges durable inbox transactions. No article version or event
    # decision is made by an individual Kafka partition or operator.
    with Inbox(("127.0.0.1", 0), Writer) as server:
        server.timeout = .25
        url = f"http://127.0.0.1:{server.server_port}"
        cmd = ["java", "-Xmx1400m", "-XX:ActiveProcessorCount=" + os.environ.get("V2_CPU", "8"),
               "--add-opens=java.base/java.lang=ALL-UNNAMED",
               "--add-opens=java.base/java.util=ALL-UNNAMED",
               "-cp", "/opt/flink-lib/*:/opt/a2live", "FlinkV2",
               topic, group, path.as_uri(), url, str(workers), restore, str(os.getpid()),
               str(config["partitions"]), str(batch), str(delay), str(config["checkpoint_ms"])]
        child = subprocess.Popen(cmd)
        try:
            while child.poll() is None:
                server.handle_request()
                if errors:
                    raise errors[0]
            raise RuntimeError(f"Flink terminated with exit {child.returncode}")
        finally:
            if child.poll() is None:
                child.kill()
                child.wait()
