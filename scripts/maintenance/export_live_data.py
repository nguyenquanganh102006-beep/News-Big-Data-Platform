"""Copy A2 operational files from HDFS to the local data tree."""

import argparse
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory
from uuid import uuid4

LAYERS = ("silver", "compact", "gold", "backups", "flink")


def export(namespace, container, output, layers):
    if not re.fullmatch(r"/[a-zA-Z0-9_-]+", namespace):
        raise ValueError("Invalid HDFS namespace")
    output = output.resolve(strict=True)
    remote = "/tmp/a2-export-" + uuid4().hex

    def docker(*args, **options):
        return subprocess.run(["docker", *args], check=True, **options)

    def hdfs(*args, **options):
        return docker("exec", container, "hdfs", "dfs", *args, **options)

    docker("exec", container, "mkdir", remote)
    try:
        listing = hdfs("-ls", namespace, capture_output=True, text=True).stdout
        available = {line.split()[-1] for line in listing.splitlines() if line.startswith("d")}
        for layer in layers:
            source = namespace + "/" + layer
            if source not in available:
                print(f"{source}: no data", flush=True)
                continue
            hdfs("-get", "-t", "8", source, remote)
            with TemporaryDirectory(prefix=".a2-export-", dir=output) as tmp:
                stage = Path(tmp)
                docker("cp", f"{container}:{remote}/{layer}", str(stage))
                files = sorted(
                    (
                        path
                        for path in (stage / layer).rglob("*")
                        if path.is_file() and not path.name.startswith(".staging-")
                    ),
                    key=lambda path: path.suffix == ".json",
                )
                for path in files:
                    dest = output / path.relative_to(stage)
                    if dest.resolve() != dest:
                        raise ValueError(f"Unexpected link: {dest}")
                    dest.parent.mkdir(parents=True, exist_ok=True)
                    path.replace(dest)
                print(f"{source}: {len(files)} files", flush=True)
    finally:
        docker("exec", container, "rm", "-r", remote)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--container", default="a2phase7-namenode-1")
    parser.add_argument("--output", type=Path, default=Path("data"))
    parser.add_argument("--layers", choices=LAYERS, nargs="+", default=LAYERS)
    args = parser.parse_args()
    export(args.namespace, args.container, args.output, args.layers)


if __name__ == "__main__":
    main()
