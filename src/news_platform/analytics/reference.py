"""Pure logical filters and before/after checks. Raw results stay local."""

import json
import unicodedata


def normalize(text, fold=False):
    value = unicodedata.normalize("NFC", text or "").casefold()
    if fold:
        return "".join(
            c
            for c in unicodedata.normalize("NFD", value.replace("đ", "d"))
            if not unicodedata.combining(c)
        )
    return value


def detail(events, articles, links, event_id):
    summary = events.filter(event_id=event_id).row(0, named=True)
    members = links.filter(event_id=event_id).join(articles, on="article_key").sort("article_key")
    if (
        members.height != summary["article_count"]
        or members["article_key"].n_unique() != members.height
    ):
        raise ValueError("Inconsistent article count")
    result = []
    for row in members.iter_rows(named=True):
        payload = json.loads(row["extraction_payload"])
        result.append(
            {
                k: row[k]
                for k in ("article_key", "source", "title", "url", "published_at", "decision")
            }
            | {k: payload.get(k) for k in ("evidence_json", "verified", "review_reasons")}
        )
    return dict(event=summary, members=result)
