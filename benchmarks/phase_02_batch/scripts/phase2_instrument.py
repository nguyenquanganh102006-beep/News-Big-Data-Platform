"""Attach exclusive A2 stage counters in a disposable, single-run process."""
from collections import Counter
import inspect
from textwrap import indent
from types import SimpleNamespace

from a2 import windows, metrics, runtime, gold
from preprocessors import history_dedup
from scripts.phase2_features import bind, WORKERS, SOURCE, START, FACTS, PLACES, END, cd


def wrap(source, first, after, name):
    start = source.index(first)
    end = source.index(after, start)
    prefix = first[:len(first)-len(first.lstrip())]
    return (source[:start] + prefix + 'with stage("' + name + '"):\n'
            + indent(source[start:end], "    ") + source[end:])


def install(store, engine, now):
    counters = SimpleNamespace(stack=[], seconds=Counter(), rows=Counter(), extra={})
    if WORKERS == 4:
        def feature_stage(block):
            return '    with stage("features"):\n' + indent(block, "    ")

        # Identical timer boundaries. B0 retains its original column loops.
        if engine:
            from scripts.phase2_features import FIELDS
            block = ("    " + ", ".join(FIELDS)
                     + " = zip(*dispatch(list(zip(titles, descriptions, bodies))))\n")
            first, second = feature_stage(block), ""
        else:
            first, second = feature_stage(SOURCE[START:FACTS]), feature_stage(SOURCE[PLACES:END])
        code = SOURCE[:START] + first + SOURCE[FACTS:PLACES] + second + SOURCE[END:]
        feature_scope = dict(vars(cd), stage=metrics.stage, dispatch=engine.map if engine else None)
        exec(code, feature_scope)
        history_dedup.detect_duplicate_articles = feature_scope["detect_duplicate_articles"]
    elif engine:
        history_dedup.detect_duplicate_articles = bind(engine)

    def read(path):
        with metrics.stage("read"):
            return store.read(path)

    def process(tagged, directory, annotations, enrich, cached):
        with metrics.stage("reuse", tagged.height):
            return original(tagged, directory, annotations, enrich, cached)

    original = windows.process_rows
    source = inspect.getsource(windows.silver_rows)
    assert source.count("pl.read_parquet(path)") == 2
    source = source.replace("pl.read_parquet(path)", "read(path)")
    source = wrap(source, "    rows = db.execute", "    frame = pl.DataFrame", "read")
    source = wrap(source, "    frame = pl.DataFrame", "    if stream:", "prepare")
    source = wrap(source, "        for day in frame", '        with stage("content_dedup"', "reuse")
    source = wrap(source, "    days = {", "    return result", "silver_layout")
    scope = dict(vars(windows), read=read, process_rows=process, write_parquet_atomic=store.write)
    exec(source, scope)
    windows.silver_rows = scope["silver_rows"]
    # Separate transaction and checkpoint cost from event reconciliation.
    src = inspect.getsource(gold.apply_gold)
    src = wrap(src, '            db.execute("COMMIT")', "            return counts", "commit")
    local = vars(gold).copy()
    exec(src, local)
    windows.apply_gold = local["apply_gold"]
    batch = inspect.getsource(windows.batch_changes).replace('stage("gold_write"', 'stage("reconcile"')
    batch = wrap(batch, "        checkpoint(", "    return bool", "commit")
    exec(batch, vars(windows))
    runtime.batch_changes = lambda rt: windows.batch_changes(rt, now)
    return counters


def breakdown(m, elapsed):
    s = m.seconds
    values = dict(read=s["read"], prepare=s["prepare"], reuse=s["reuse"],
                  filter_extract=s["filtering"]+s["extraction"], dedup=s["content_dedup"],
                  matching=s["matching"]+s["text_model"], reconcile=s["reconcile"]+s["aggregation"],
                  writes=s["silver_write"]+s["silver_layout"]+s["gold_write"])
    if WORKERS == 4:
        values["features"] = s["features"]
        m.rows["features"] = m.rows["content_dedup"]
    values["commit_publish_other"] = elapsed-sum(values.values())
    if values["commit_publish_other"] < 0:
        raise ValueError("overlapping timers")
    return values
