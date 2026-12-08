"""Adversarial typed-value fixture for document serving controls."""
import duckdb

from serving_snapshot import export_duckdb


def synthetic_fixture(target):
    source = target / 'synthetic.duckdb'
    with duckdb.connect(str(source)) as db:
        db.execute('CREATE TABLE canonical_probe(id BIGINT,body VARCHAR,payload JSON,urls VARCHAR[],ts TIMESTAMPTZ,deaths INTEGER)')
        db.execute("INSERT INTO canonical_probe VALUES (1,?,JSON 'null',?,TIMESTAMPTZ '2026-12-02 10:00:00+07',NULL),(2,'',NULL,NULL,NULL,0)",
            ['English\u2029Tiếng Việt', ['https://example/a', None, '']])
        db.execute('CREATE VIEW canonical_probe_summary AS SELECT deaths,count(*) AS events FROM canonical_probe GROUP BY deaths')
    export_duckdb(source, target / 'synthetic_fixture', 'canonical_')
    return target / 'synthetic_fixture'
