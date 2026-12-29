"""Incremental L1. Keep all observed history addressable for late arrivals.

Time and signature postings select a *view* over an inclusive 24 h interval.
Evicting rows at the largest observed timestamp would change out-of-order
decisions. Neither zeros nor exact hashes imply a duplicate on their own.
"""
from bisect import bisect_left, bisect_right, insort_right
from collections import defaultdict
from datetime import timedelta
from hashlib import sha256
from time import perf_counter

from phase3.pipeline import FIELDS_RAW, entry
from scripts.phase2_features import FIELDS, SOURCE, features
from preprocessors import content_dedup as cd


# Extract the exact business predicates used by A2. Like phase2_features, fail
# closed at import if a source boundary changes. Do not edit production code.
_scope = vars(cd).copy()
_unpack = ", ".join(FIELDS)
_signature = SOURCE[SOURCE.index("    def signature"):SOURCE.index("    signatures=")]
_guard = SOURCE[SOURCE.index("    def compatible"):SOURCE.index("    dates =")]
exec("def get_signature():\n" + _signature + "    return signature\n"
     "def guards(items, languages):\n"
     "    structured = {}\n"
     f"    {_unpack} = zip(*items)\n"
     + _guard + "    return compatible\n", _scope)
signature = _scope["get_signature"]()
guards = _scope["guards"]

# Retain the original full-window corpus and row order for fit_transform,
# including unrelated languages and signatures. The ordered canonical loop
# only needs the target signature + exact title guard block. No member of
# another block can suppress a member of this one. Use A2's own decision code.
_fit = SOURCE[SOURCE.index("    vectors = None"):SOURCE.index("    order = sorted")]
_facts = SOURCE[SOURCE.index("    facts_cache="):SOURCE.index("    from events.profile")]
_tail = SOURCE[SOURCE.index("    order = sorted"):SOURCE.index("    return clean.with_columns([\n        pl.Series(\"is_duplicate\"")]
exec("def decide(corpus, selected):\n"
     "    texts = [e[2][0] for e in corpus]\n"
     "    documents = leads = texts\n"
     "    body_texts = [e[2][3] for e in corpus]\n"
     + _fit +
     "    if vectors is not None:\n"
     "        vectors = vectors[selected]\n"
     "        lead_vectors = lead_vectors[selected]\n"
     "    group = [corpus[i] for i in selected]\n"
     "    dates = [e[0] for e in group]\n"
     "    keys = [e[1]['article_key'] for e in group]\n"
     "    sources = [e[1]['source'] for e in group]\n"
     "    languages = [e[1]['language'] for e in group]\n"
     "    items = [e[2] for e in group]\n"
     f"    {_unpack} = zip(*items)\n"
     "    count = len(group)\n"
     "    documents = leads\n"
     "    signatures = [None]*count\n"
     "    threshold = DUPLICATE_SIMILARITY_THRESHOLD\n"
     "    window_hours = DUPLICATE_WINDOW_HOURS\n"
     "    compatible = guards(items, languages)\n"
     + _facts + _tail +
     "    return (is_duplicate[-1], duplicate_of[-1], similarities[-1],\n"
     "            candidate_of[-1], candidate_similarity[-1])\n", _scope)
decide = _scope["decide"]
WINDOW = timedelta(hours=cd.DUPLICATE_WINDOW_HOURS)


def precompute(row):
    """JSON-safe payload for independent L1 workers, never part of Silver."""
    lead, desc, tokens, body, copy_key, title, enough, places, roads = features(
        (row["title"],row["description"],row["content"]))
    return [lead, desc, sorted(tokens), body, copy_key,
            [sorted(title[0]),title[1],sorted(title[2])], enough, places, sorted(roads)]


def _entry(row, prepared):
    if prepared is None:
        return entry(row)
    lead, desc, tokens, body, copy_key, title, enough, places, roads = prepared
    data = (lead,desc,frozenset(tokens),body,tuple(map(tuple,copy_key)),
            (frozenset(title[0]),tuple(title[1]),frozenset(title[2])), enough,places,set(roads))
    return cd._utc(row["pub_date"]), {k:row[k] for k in FIELDS_RAW}, data


def _block(item):
    # All V1-compatible pairs have these equal. Missing language is a wildcard,
    # handled by the original predicate, not by unconditional language routing.
    feat = item[2]
    if not feat[6] or not feat[0]:
        return None
    return signature(feat[0]), signature(feat[3]), feat[5][:2]


def _digest(item):
    h = sha256()
    for field in ("title","description","content"):
        b = (item[1].get(field) or "").encode()
        h.update(len(b).to_bytes(8,"big"))
        h.update(b)
    return h.digest()


def _range(postings, timestamp):
    return (bisect_left(postings,(timestamp-WINDOW,)), bisect_right(postings,(timestamp,float("inf"))))


class Index:
    def __init__(self, history=()):
        self.entries = []
        self.times = []
        self.by_id = {}
        self.by_url = defaultdict(list)
        self.by_content = defaultdict(list)
        self.by_block = defaultdict(list)
        for item in history:
            self.append(item)

    def __len__(self):
        return len(self.entries)

    def append(self, item):
        stamp, raw, _ = item
        k = raw["article_key"]
        if k in self.by_id:
            if self.entries[self.by_id[k]][1] != raw:
                raise ValueError("changed revision for the same article ID")
            return
        idx = len(self.entries)
        self.by_id[k] = idx
        self.entries.append(item)
        posting = (stamp,idx)
        insort_right(self.times, posting)
        insort_right(self.by_url[raw["normalized_url"]], posting)
        insort_right(self.by_content[_digest(item)], posting)
        block = _block(item)
        if block is not None:
            insort_right(self.by_block[block], posting)

    def exact(self, item):
        """Active ID / URL / exact payload matches. These still need V1 guards."""
        stamp, raw, _ = item
        ids = set()
        k = self.by_id.get(raw["article_key"])
        if k is not None and stamp-WINDOW <= self.entries[k][0] <= stamp:
            ids.add(k)
        for postings in (self.by_url.get(raw["normalized_url"],()),
                         self.by_content.get(_digest(item),())):
            lo, hi = _range(postings,stamp)
            ids.update(i for _,i in postings[lo:hi])
        return ids

    def tag(self, row, prepared=None):
        start = perf_counter()
        cached = row.pop("_v2_features", None)
        current = _entry(row, cached if prepared is None else prepared)
        stamp = current[0]
        left,right = _range(self.times, stamp)
        bucket = self.by_block.get(_block(current),())
        lo,hi = _range(bucket, stamp)
        exact = self.exact(current)
        positions = [i for _,i in bucket[lo:hi]]
        pairs = 0
        if positions:
            group = [self.entries[i] for i in positions]+[current]
            compatible = guards([x[2] for x in group], [x[1]["language"] for x in group])
            pairs = sum(compatible(-1,i) for i in range(len(positions)))
        lookup = perf_counter()
        result = (False,None,None,None,None)
        if pairs:
            # Preserve original observation order even after out-of-order inserts.
            ids = sorted(i for _,i in self.times[left:right])
            block = set(positions)
            selected = [j for j,i in enumerate(ids) if i in block]+[len(ids)]
            result = decide([self.entries[i] for i in ids]+[current], selected)
        duplicate, original, similarity, candidate, score = result
        row.update(is_duplicate=duplicate, duplicate_of_article_key=original,
                   duplicate_similarity=similarity, duplicate_algorithm=cd.DUPLICATE_ALGORITHM_VERSION,
                   duplicate_status="duplicate" if duplicate else "candidate" if candidate else "unique",
                   duplicate_candidate_of_article_key=candidate, duplicate_candidate_similarity=score)
        metrics = dict(l1_lookup=(lookup-start)*1000, l1_decision=(perf_counter()-lookup)*1000,
                       active_l1=right-left, candidate_pairs=pairs, exact_hits=len(exact))
        return current, metrics
