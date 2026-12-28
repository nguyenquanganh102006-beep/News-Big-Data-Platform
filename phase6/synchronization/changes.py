"""Revision-ordered Gold changes for the isolated Phase 6 trace."""
from dataclasses import dataclass, replace

import polars as pl

GOLD = ("events", "articles", "links", "reviews")


def key(name):
    return "event_id" if name == "events" else "article_key"


def _difference(old, new, pk):
    if old.schema != new.schema:
        raise ValueError(f"Schema drift at {pk}")
    if new is old:
        return new.head(0), (), ()
    if new[pk].null_count() or new[pk].n_unique() != new.height:
        raise ValueError(f"Invalid {pk}")
    removed = old.select(pk).join(new.select(pk), on=pk, how="anti")
    added = new.join(old.select(pk), on=pk, how="anti")
    joined = new.join(old, on=pk, how="inner", suffix="_old")
    modified = joined.filter(pl.any_horizontal(
        pl.col(k).ne_missing(pl.col(k+"_old")) for k in new.columns if k != pk
    )).select(new.columns)
    return added.vstack(modified), tuple(removed[pk]), tuple(added[pk])


@dataclass(frozen=True)
class ChangeSet:
    revision: int
    action: str
    upserts: dict
    deletes: dict
    inserts: dict
    commit: str = ""

    @classmethod
    def between(cls, before, after, revision, action):
        if revision < 1:
            raise ValueError("Invalid revision")
        writes, deletes, inserts = {}, {}, {}
        for name in GOLD:
            rows, removed, added = _difference(before[name], after[name], key(name))
            if rows.height:
                writes[name] = rows
            if removed:
                deletes[name] = removed
            if added:
                inserts[name] = added
        if action == "replay" and (writes or deletes):
            raise ValueError("Replay must preserve logical state")
        if any(n in writes or n in deletes for n in ("events", "articles", "links")):
            for n in ("events", "articles"):
                pk = key(n)
                if after["links"].select(pk).join(after[n].select(pk), on=pk, how="anti").height:
                    raise ValueError("Orphan membership")
        return cls(revision, action, writes, deletes, inserts)

    def affected(self, name):
        pk = key(name)
        ids = set(self.upserts[name][pk]) if name in self.upserts else set()
        if name in ("articles", "links", "catalog"):
            for related in ("links", "articles"):
                if name == "catalog" and related == "articles":
                    continue
                if related in self.upserts:
                    ids.update(self.upserts[related]["article_key"])
                ids.update(self.deletes.get(related, ()))
        if name == "extracted":
            return self.affected("articles")
        return sorted(ids)

    def project(self, frames, fetch=None):
        """Refresh only affected denormalized fields, including link dependants."""
        from phase6.engines.queries import projections
        if not self.upserts and not self.deletes:
            return self
        subset = {}
        for name, frame in frames.items():
            ids = self.affected(name)
            if not ids:
                subset[name] = frame.head(0)
            elif fetch and name in GOLD:
                subset[name] = fetch(name, ids)
            else:
                subset[name] = frame.filter(pl.col(key(name)).is_in(ids))
        projected = projections(subset)
        return replace(self, upserts={n:f for n,f in projected.items() if f.height and n != "extracted"})
