"""Split only independent feature construction. Always run the original ordered tail."""
import inspect
import os
from concurrent.futures import ProcessPoolExecutor
from multiprocessing import get_context
from unittest.mock import patch

from preprocessors import content_dedup as cd

WORKERS = int(os.environ.get("PHASE2_WORKERS", "2"))
if WORKERS not in (2, 4):
    raise ValueError("PHASE2_WORKERS must be 2 (v1) or 4 (v2)")
# Cap nested worker parallelism before Polars/BLAS are imported. The common
# driver and B0 keep their existing four-thread Polars budget.
WORKER_ENV = dict(POLARS_MAX_THREADS="1", OPENBLAS_NUM_THREADS="1",
                  OMP_NUM_THREADS="1", MKL_NUM_THREADS="1") if WORKERS == 4 else {}

SOURCE = inspect.getsource(cd.detect_duplicate_articles)
START = SOURCE.index("    leads =")
FACTS = SOURCE.index("    facts_cache=")
PLACES = SOURCE.index("    from events.profile import text_profile")
END = SOURCE.index("    structured=")
FIELDS = ("leads", "plain_descriptions", "description_sets", "body_texts",
          "copy_keys", "title_guards", "sufficient", "place_profiles", "english_roads")
# Reuse source verbatim so the adapter cannot drift from the guards in A2.
_scope = vars(cd).copy()
exec("def features(row):\n    titles, descriptions, bodies = zip(row)\n"
     + SOURCE[START:FACTS] + SOURCE[PLACES:END]
     + "    return " + ", ".join(field+"[0]" for field in FIELDS) + "\n", _scope)
_feature = _scope["features"]


def features(row):
    return _feature(row)


def bind(engine):
    scope = dict(vars(cd), dispatch=engine.map)
    code = (SOURCE[:START] + "    " + ", ".join(FIELDS)
            + " = zip(*dispatch(list(zip(titles, descriptions, bodies))))\n"
            + SOURCE[FACTS:PLACES] + SOURCE[END:])
    exec(code, scope)
    return scope["detect_duplicate_articles"]


def partition(rows):
    return os.getpid(), list(map(features, rows))


class Pool:
    def __init__(self):
        self.pool = ProcessPoolExecutor(WORKERS, mp_context=get_context("spawn"))
        self.stats = dict(tasks=0, workers=0, partitions=0)
        self.pids = set()

    def map(self, rows):
        size = (len(rows) + WORKERS - 1) // WORKERS
        blocks = [rows[i*size:(i+1)*size] for i in range(WORKERS)]
        # The executor only spawns children when the first tasks arrive.
        with patch.dict(os.environ, WORKER_ENV):
            results = list(self.pool.map(partition, blocks))
        self.pids.update(pid for pid, _ in results)
        self.stats.update(tasks=self.stats["tasks"]+WORKERS, partitions=WORKERS, workers=len(self.pids))
        return [r for _, block in results for r in block]

    def close(self):
        self.pool.shutdown()
