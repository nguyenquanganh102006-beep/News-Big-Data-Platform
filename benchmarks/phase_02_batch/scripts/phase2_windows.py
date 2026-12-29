"""Post-run read-only profile of rows that reached A2 dedup, without replaying Batch."""
import json

import duckdb

from scripts.phase2_state import OUT, ROOT, end, fingerprint
from scripts.phase2_v2 import LOADS


def profile(name):
    folder = ROOT/name
    meta = json.loads((OUT/(name+".json")).read_text())
    assert fingerprint(folder) == meta["sha256"]
    with duckdb.connect(str(folder/"state.duckdb"), read_only=True) as db:
        db.execute("SET threads=1; SET TimeZone='UTC'")
        # Frozen runs disable fetching. Valid Stream content therefore matches the journal.
        row = db.execute("""WITH window_rows AS (
            SELECT p.article_key, p.source, p.batch_dirty, p.label,
               payload->>'language' AS lang, length(payload->>'title') AS title_len,
               length(payload->>'description') AS description_len,
               length(payload->>'content') AS body_len
            FROM processing_state p JOIN raw_articles USING(article_key)
            WHERE published_at BETWEEN ?::TIMESTAMPTZ - INTERVAL '72 hours' AND ?)
            SELECT count(*) AS articles, count(DISTINCT source) AS sources,
                count(*) FILTER(WHERE lang='vi') AS vi, count(*) FILTER(WHERE lang='en') AS en,
                count(*) FILTER(WHERE batch_dirty) AS dirty, count(*) FILTER(WHERE label='accident') AS accidents,
                count(*) FILTER(WHERE body_len>0) AS with_body, sum(body_len) AS body_chars,
                sum(title_len+description_len+body_len) AS chars,
                quantile_cont(body_len, [0.5,0.95,0.99]) AS body_p50_p95_p99
            FROM window_rows""", [end(name),end(name)])
        result = dict(zip([col[0] for col in row.description], row.fetchone()))
    observed = json.loads((OUT/"v2/raw"/f"B0-{name}-1.json").read_text())
    assert result["articles"] == observed["rows"]["content_dedup"]
    result["matching"] = observed["rows"]["matching"]
    return result


if __name__ == "__main__":
    result = {name:profile(name) for name in LOADS}
    (OUT/"v2/windows.json").write_text(json.dumps(result, indent=2)+"\n")
    print(result)
