import json
import time
from pathlib import Path
from uuid import uuid4

from news_platform.config import DATA_ARTIFACTS_DIR

STREAM_HOURS = 4
BATCH_HOURS = 72
BATCH_SECONDS = 86_400
CRAWL_SECONDS = 300
SCAN_SECONDS = 5

HOME = Path(DATA_ARTIFACTS_DIR) / "a2"
CURRENT = HOME / "current.json"


def atomic_json(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + "." + uuid4().hex + ".tmp")
    temporary.write_text(
        json.dumps(value, ensure_ascii=False, indent=2, default=str), encoding="utf-8"
    )
    # Windows readers/OneDrive can briefly deny the replace even though the
    # writer owns its unique temporary file. Preserve the previous checkpoint.
    for attempt in range(10):
        try:
            temporary.replace(path)
            return
        except PermissionError:
            if attempt == 9:
                temporary.unlink(missing_ok=True)
                raise
            time.sleep(min(0.02 * 2**attempt, 0.2))
