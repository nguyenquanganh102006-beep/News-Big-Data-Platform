"""Run local Flink and acknowledge only completed writes from the shared A2 owner."""
from http.server import BaseHTTPRequestHandler, HTTPServer
import os
from pathlib import Path
import subprocess


def run(topic, group, checkpoint, tuning, handle, ready):
    # A single HTTP server on loopback keeps all mutations on the owner
    # thread. Flink's keyed operator blocks while the sink is busy.
    errors = []

    class Writer(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            try:
                if self.path == "/ready":
                    ready()
                elif self.path.startswith("/data/"):
                    length = int(self.headers["Content-Length"])
                    payload = self.rfile.read(length)
                    if len(payload) != length:
                        raise EOFError("incomplete record")
                    handle(int(self.path.split("/")[-1]), payload)
                else:
                    raise ValueError("unknown callback")
            except Exception as error:
                errors.append(error)
                self.send_error(500)
                return
            self.send_response(204)
            self.end_headers()

    path = Path(checkpoint)
    path.mkdir(parents=True, exist_ok=True)
    latest = max(path.glob("*/chk-*/_metadata"), key=lambda p: p.stat().st_mtime_ns, default=None)
    restore = latest.as_uri() if latest else ""
    print("Flink checkpoint restore", restore or "fresh")
    with HTTPServer(("127.0.0.1", 0), Writer) as server:
        server.timeout = .25
        url = f"http://127.0.0.1:{server.server_port}"
        cmd = ["java", "-Xmx1400m", "-XX:ActiveProcessorCount=4",
               "--add-opens=java.base/java.lang=ALL-UNNAMED",
               "--add-opens=java.base/java.util=ALL-UNNAMED",
               "-cp", "/opt/flink-lib/*:/opt/phase3", "FlinkBridge",
               topic, group, path.as_uri(), url, str(int(tuning)), restore, str(os.getpid())]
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
