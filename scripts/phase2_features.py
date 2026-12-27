"""Split only independent feature construction. Always run the original ordered tail."""
import inspect
import os
from concurrent.futures import ProcessPoolExecutor
from multiprocessing import get_context

from preprocessors import content_dedup as cd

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
        self.pool = ProcessPoolExecutor(2, mp_context=get_context("spawn"))
        self.stats = dict(tasks=0, workers=0, partitions=0)
        self.pids = set()

    def map(self, rows):
        mid = (len(rows)+1)//2
        results = list(self.pool.map(partition, [rows[:mid], rows[mid:]]))
        self.pids.update(pid for pid, _ in results)
        self.stats.update(tasks=self.stats["tasks"]+2, partitions=2, workers=len(self.pids))
        return [r for _, block in results for r in block]

    def close(self):
        self.pool.shutdown()
