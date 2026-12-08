"""Read native immutable A2 publications during a private live trial.

This includes the dashboard database reader and consistency checks, not browser
rendering. Each request pins ONE manifest/generation, even if the pointer moves.
"""
import json
from pathlib import Path
import threading
import time

import polars as pl


def inspect_generation(archive, pointer):
    from dashboard.data import read_database
    root = Path(archive).resolve()
    generation = (root/pointer['path']).resolve()
    assert generation.is_relative_to(root/'dashboard_snapshots'), 'Publication escaped its private snapshot root'
    saved = json.loads((generation/'manifest.json').read_text(encoding='utf-8'))
    assert saved == pointer, 'Pointer and immutable generation disagree'
    assert pointer['batch_revision'] <= pointer['revision'], 'Batch revision is ahead of its journal'
    count = pl.scan_parquet(generation/'articles.parquet').select(pl.len()).collect().item()
    assert count == pointer['articles'], 'Silver snapshot does not match manifest'
    facts = {}
    for mode, relative, counts in (
        ('batch', 'gold/batch/canonical.duckdb', pointer['pipeline_counts']['gold']),
        ('stream', 'gold/streaming/provisional.duckdb', pointer['pipeline_counts']['streaming']),
    ):
        path = generation/relative
        if not path.exists():
            assert not counts.get('articles') and not counts.get('events'), (mode, 'Missing nonempty Gold')
            continue
        data = read_database(path, lightweight=True)
        events, articles, links, reviews = (data[key] for key in ('events', 'articles', 'links', 'reviews'))
        event_ids = set(events['event_id'])
        article_keys = set(articles['article_key'])
        linked = set(links['article_key'])
        assert len(event_ids) == len(events) and len(article_keys) == len(articles), 'Repeated primary keys'
        assert linked <= article_keys and set(links['event_id']) <= event_ids, 'Dangling event evidence'
        assert not links['article_key'].duplicated().any(), 'One article linked more than once'
        assert len(events) == counts['events'] and len(articles) == counts['articles'], (mode, 'Manifest Gold counts differ')
        assert len(reviews) == counts['pending_reviews'], (mode, 'Manifest review counts differ')
        facts[mode] = {'events': len(events), 'articles': len(articles), 'links': len(links), 'reviews': len(reviews)}
    return {'generation': pointer['path'], 'revision': pointer['revision'],
            'batch_revision': pointer['batch_revision'], 'articles': count, 'facts': facts}


class PublicationReaders:
    def __init__(self, archive, clients, interval=.1):
        assert clients in (1, 5, 10)
        self.archive = Path(archive)
        self.clients, self.interval = clients, interval
        self.stop = threading.Event()
        self.rows, self.errors, self.threads = [], [], []

    def start(self):
        assert not self.threads
        self.threads = [threading.Thread(target=self._read, args=(index,), daemon=True)
                        for index in range(self.clients)]
        for thread in self.threads:
            thread.start()

    def _read(self, index):
        previous = previous_batch = -1
        try:
            while not self.stop.is_set():
                pointer = self.archive/'dashboard_current.json'
                if pointer.exists():
                    started = time.perf_counter()
                    manifest = json.loads(pointer.read_text(encoding='utf-8'))
                    row = inspect_generation(self.archive, manifest)
                    assert row['revision'] >= previous, 'Reader observed a revision rollback'
                    assert row['batch_revision'] >= previous_batch, 'Reader observed a batch revision rollback'
                    previous = row['revision']
                    previous_batch = row['batch_revision']
                    self.rows.append(dict(client=index, at=started, seconds=time.perf_counter()-started, **row))
                self.stop.wait(self.interval)
        except BaseException as error:
            self.errors.append({'client': index, 'error': repr(error)})
            self.stop.set()

    def finish(self):
        self.stop.set()
        for thread in self.threads:
            thread.join(timeout=30)
        assert not any(thread.is_alive() for thread in self.threads), 'Publication reader did not stop'
        assert not self.errors, self.errors
        assert {row['client'] for row in self.rows} == set(range(self.clients)), 'Not every client read a publication'
        generations = {row['generation'] for row in self.rows}
        assert len(generations) >= 2, 'No observation across multiple live publications'
        ordered = sorted(row['seconds'] for row in self.rows)
        return {'passed': True, 'clients': self.clients, 'reads': len(self.rows),
                'generations_observed': len(generations),
                'request_p50_seconds': ordered[int((len(ordered)-1)*.5)],
                'request_p95_seconds': ordered[int((len(ordered)-1)*.95)],
                'request_p99_seconds': ordered[int((len(ordered)-1)*.99)],
                'reads_per_client': {str(index): sum(row['client']==index for row in self.rows)
                                     for index in range(self.clients)},
                'scope': 'Native immutable publications read during live writes; dashboard data reader and consistency checks; no browser rendering or cold-cache claim'}
