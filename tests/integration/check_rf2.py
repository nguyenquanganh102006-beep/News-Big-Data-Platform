"""Read-only RF2 check for a quiescent Phase 7 HDFS namespace."""

import json
import re
from urllib.request import urlopen


def audit(text):
    files = re.findall(r"^/.*? replicated: replication=(\d+),", text, re.M)
    defaults = re.findall(r"Default replication factor:\s*(\d+)", text)
    counts = re.findall(r"Total files:\s*(\d+)", text)
    means = re.findall(r"Average block replication:\s*([\d.]+)", text)
    if (
        not files
        or len(files) != sum(map(int, counts))
        or set(files) != {"2"}
        or defaults != ["2"]
        or list(map(float, means)) != [2.0]
        or not re.search(r"^Status: HEALTHY\s*$", text, re.M)
    ):
        raise ValueError("Incomplete or unhealthy HDFS inventory, or RF2 mismatch")
    for name in (
        "Under-replicated blocks",
        "Over-replicated blocks",
        "Missing blocks",
        "Corrupt blocks",
    ):
        if not re.search(rf"^\s*{name}:\s*0\b", text, re.M):
            raise ValueError(name)
    return {
        "path": "/a2",
        "files_checked": len(files),
        "replication": 2,
        "average_block_replication": 2.0,
        "status": "HEALTHY",
    }


if __name__ == "__main__":
    with urlopen("http://127.0.0.1:19877/fsck?path=/a2&files=1", timeout=30) as response:
        print(json.dumps(audit(response.read().decode())))
