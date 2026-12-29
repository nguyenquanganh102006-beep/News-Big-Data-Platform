"""Private, disposable V4 normalization journal. Never opens a persistent state path."""

import sqlite3
from pathlib import Path
from datetime import datetime, timezone


class ScratchConnection(sqlite3.Connection):
    def execute(self, sql, *args):
        if sql in ("SET threads=1", "SET memory_limit='768MB'"):
            return
        return super().execute(sql, *args)


def scratch_class(original):
    class ScratchState(original):
        def __init__(self, path):
            path = Path(path)
            if (
                path.name != "articles.duckdb"
                or path.exists()
                or path.parent.parent != Path("/tmp")
            ):
                raise RuntimeError("Expected a new, disposable history journal")
            self.db = sqlite3.connect("", isolation_level=None, factory=ScratchConnection)
            self.db.create_function("now", 0, lambda: datetime.now(timezone.utc).isoformat())
            self.db.executescript("""
                PRAGMA cache_size=-65536;
                CREATE TABLE raw_articles(article_key TEXT PRIMARY KEY,payload TEXT NOT NULL,
                  fingerprint TEXT NOT NULL,bronze_reference TEXT NOT NULL,last_seen TEXT);
                CREATE TABLE processing_state(article_key TEXT PRIMARY KEY,published_at TEXT NOT NULL,
                  source TEXT,stream_dirty INTEGER,batch_dirty INTEGER,revisit INTEGER,duplicate_of TEXT);
                CREATE TABLE kafka_messages(topic TEXT,partition_id INTEGER,offset_id INTEGER,
                  article_key TEXT,status TEXT NOT NULL,error TEXT,raw_message TEXT,message_fingerprint TEXT,
                  PRIMARY KEY(topic,partition_id,offset_id));
                CREATE TABLE runtime_meta(key TEXT PRIMARY KEY,value INTEGER NOT NULL);
                INSERT INTO runtime_meta VALUES ('revision',0);
            """)

    return ScratchState
