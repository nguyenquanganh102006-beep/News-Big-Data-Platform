"""Check historical inputs without executing a benchmark or touching running services."""

import argparse
import ast
from hashlib import sha256
from pathlib import Path
import re
import subprocess

BASE = "5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec"
HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
PHASES = ROOT / "benchmarks"


def original_path(path: Path) -> str:
    """Reverse the archive layout for the paths recorded in the old manifests."""
    stage, kind, *rest = path.relative_to(PHASES).parts
    if kind != "reports":
        return "/".join((kind, *rest))
    if stage.startswith(("phase_00_", "phase_01_", "phase_02_")):
        return "/".join(("docs/benchmark", *rest))
    if stage.startswith("phase_07_"):
        return "/".join(("docs/phase7", *rest))
    return "/".join(("docs", *rest))


def fingerprint(path: Path) -> str:
    data = path.read_bytes()
    if path.suffix not in {".png", ".gz", ".jar"} and b"\0" not in data:
        data = data.replace(b"\r\n", b"\n")
    return sha256(data).hexdigest()


def check() -> None:
    inventory = (HERE / "archive.sha256").read_text(encoding="utf-8").splitlines()
    errors = []
    scripts = 0
    for line in inventory:
        expected, name = line.split("  ", 1)
        path = PHASES / name
        if not path.is_file() or fingerprint(path) != expected:
            errors.append(f"Missing or changed: {path}")
            continue
        if path.suffix == ".py":
            ast.parse(path.read_bytes(), filename=str(path))
            scripts += 1
        if path.suffix == ".md":
            for link in re.findall(r"\]\(([^)]*)\)", path.read_text(encoding="utf-8")):
                if not link.startswith(("http:", "https:", "#")):
                    if not (path.parent / link.split("#")[0]).exists():
                        errors.append(f"Missing link in {name}: {link}")
    if errors:
        raise SystemExit("\n".join(errors))
    print(f"Checked {len(inventory)} archived files, including {scripts} Python modules.")


def prepare(destination: Path) -> None:
    """Recover exact original imports, Docker contexts and manifest paths outside the repo."""
    dest = destination.resolve()
    if dest.exists() or dest.is_relative_to(ROOT):
        raise SystemExit("Select a new directory outside the repository.")
    git = ["git", "-C", str(ROOT)]
    if subprocess.run([*git, "cat-file", "-e", BASE + "^{commit}"]).returncode:
        raise SystemExit("Historical revision missing. Fetch full project history first.")
    subprocess.run([*git, "worktree", "add", "--detach", str(dest), BASE], check=True)
    print(f"Frozen checkout ready at {dest}. No benchmark or service has been started.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--check", action="store_true", help="verify archived checksums and syntax")
    group.add_argument("--prepare", type=Path, metavar="DEST", help="recover a frozen checkout")
    options = parser.parse_args()
    check()
    if options.prepare:
        prepare(options.prepare)
