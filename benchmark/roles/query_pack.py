"""Normalized W6 facts and SQL. Setup/materialization is not query latency.

All facts come from one private immutable Gold generation through the dashboard
reader, including its selected-evidence geography and local publication dates.
This is an isolated query workload, not an end-to-end dashboard timing claim.
"""
import json,time
from decimal import Decimal
from pathlib import Path
import duckdb
import pandas as pd

QUERIES={
    'overview':'''SELECT count(*) AS events,sum(total_fatalities) AS fatalities,sum(total_injuries) AS injuries,
                        count(total_fatalities) AS fatalities_known,count(total_injuries) AS injuries_known,
                        count(DISTINCT country) AS countries FROM events''',
    'daily':'''SELECT recorded_day,count(*),sum(total_fatalities),sum(total_injuries),
                     count(total_fatalities),count(total_injuries) FROM events GROUP BY recorded_day ORDER BY recorded_day''',
    'monthly':'''SELECT recorded_month,count(*),sum(total_fatalities),sum(total_injuries),
                       count(total_fatalities),count(total_injuries) FROM events GROUP BY recorded_month ORDER BY recorded_month''',
    'countries':'''SELECT country,count(*),sum(total_fatalities),sum(total_injuries)
                       FROM events GROUP BY country ORDER BY country NULLS FIRST''',
    'localities':'''SELECT country,region,city,province,district,count(*) FROM events
                       GROUP BY country,region,city,province,district
                       ORDER BY country NULLS FIRST,region NULLS FIRST,city NULLS FIRST,province NULLS FIRST,district NULLS FIRST''',
    'source_evidence':'''SELECT source,count(*) FROM articles GROUP BY source ORDER BY source''',
    'event_evidence':'''SELECT e.event_id,count(l.article_key),min(a.published_at),max(a.published_at)
                       FROM events e LEFT JOIN event_articles l ON l.event_id=e.event_id
                       LEFT JOIN articles a ON a.article_key=l.article_key
                       GROUP BY e.event_id ORDER BY e.event_id''',
    'pending_review_status':'''SELECT status,count(*) FROM match_reviews GROUP BY status ORDER BY status''',
}

DDL='''CREATE TABLE events(event_id VARCHAR PRIMARY KEY,first_published_at TIMESTAMPTZ,
        total_fatalities BIGINT,total_injuries BIGINT,country VARCHAR,region VARCHAR,city VARCHAR,
        province VARCHAR,district VARCHAR,recorded_day DATE,recorded_month DATE);
CREATE TABLE articles(article_key VARCHAR PRIMARY KEY,source VARCHAR,title VARCHAR,published_at TIMESTAMPTZ);
CREATE TABLE event_articles(article_key VARCHAR,event_id VARCHAR);
CREATE TABLE match_reviews(article_key VARCHAR,status VARCHAR);
CREATE TABLE generation(value BIGINT);
INSERT INTO generation VALUES(0);'''


def prepare(database,destination):
    from dashboard.data import read_dashboard_database
    started=time.perf_counter()
    snapshot=read_dashboard_database(database)
    tables={}
    events=snapshot['events'].copy()
    dates=pd.to_datetime(events['first_published_at'],utc=True).dt.tz_convert('Asia/Ho_Chi_Minh')
    events['recorded_day']=dates.dt.date
    events['recorded_month']=events['recorded_day'].map(lambda value:value.replace(day=1) if pd.notna(value) else None)
    columns=['event_id','first_published_at','total_fatalities','total_injuries','country','region','city','province','district','recorded_day','recorded_month']
    for column in columns:
        if column not in events:events[column]=None
    tables['events']=events[columns]
    for name,columns in [('articles',['article_key','source','title','published_at']),
                         ('event_articles',['article_key','event_id']),('match_reviews',['article_key','status'])]:
        frame=snapshot[{'event_articles':'links','match_reviews':'reviews'}.get(name,name)].copy()
        for column in columns:
            if column not in frame:frame[column]=None
        tables[name]=frame[columns]
    destination=Path(destination)
    assert not destination.exists(),'Do not replace a prepared query fixture'
    with duckdb.connect(str(destination)) as connection:
        connection.execute(DDL)
        for name,frame in tables.items():
            connection.register('incoming',frame)
            connection.execute('INSERT INTO '+name+' SELECT * FROM incoming')
            connection.unregister('incoming')
        connection.execute('CHECKPOINT')
    return {'setup_seconds':time.perf_counter()-started,'rows':{name:len(frame) for name,frame in tables.items()},
            'scope':'Normalized dashboard query-only facts; reviews contain pending entries only, as selected by the dashboard reader; original Gold unchanged; read/materialization time reported separately'}


def logical_result(rows):
    # PostgreSQL SUM(bigint) returns NUMERIC; DuckDB returns an integer. Compare
    # exact integer values, never float-round casualties or turn SQL NULL into 0.
    def normalize(value):
        if isinstance(value,Decimal):
            if not value.is_finite() or value!=value.to_integral_value():
                raise ValueError('Unexpected nonintegral aggregate in integer query pack')
            return int(value)
        if isinstance(value,(tuple,list)):return [normalize(item) for item in value]
        return value
    return json.loads(json.dumps(normalize(rows),default=str,ensure_ascii=False))


def results(connection):
    return {name:logical_result(connection.execute(sql).fetchall())
            for name,sql in QUERIES.items()}
