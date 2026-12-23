"""P5 dashboard queries on the W6 normalized tables. Keep P3 controls frozen."""
from query_pack import QUERIES, logical_result


def workload(event_id, terms=('tai nạn', 'crash')):
    if not isinstance(event_id, str) or not event_id.strip():
        raise ValueError('Choose an event from the frozen fixture')
    if not terms or any(not isinstance(t, str) or not t.strip() for t in terms):
        raise ValueError('Expected nonempty literal search terms')
    queries = {name: (sql, []) for name, sql in QUERIES.items()}
    queries.update({
        'province_totals': ('''
            SELECT country, region, province, count(*),
                   sum(total_fatalities), sum(total_injuries)
            FROM events GROUP BY country, region, province
            ORDER BY country NULLS FIRST, region NULLS FIRST, province NULLS FIRST
        ''', []),
        'top_events': ('''
            SELECT e.event_id, count(DISTINCT l.article_key) AS reports
            FROM events e LEFT JOIN event_articles l ON l.event_id=e.event_id
            GROUP BY e.event_id ORDER BY reports DESC, e.event_id LIMIT 20
        ''', []),
        'pending_list': ('''
            SELECT r.article_key, a.title, a.source, a.published_at
            FROM match_reviews r LEFT JOIN articles a ON a.article_key=r.article_key
            WHERE r.status='pending'
            ORDER BY a.published_at DESC NULLS LAST, r.article_key
        ''', []),
        'event_articles': ('''
            SELECT a.article_key, a.title, a.source, a.published_at
            FROM articles a WHERE EXISTS (
                SELECT 1 FROM event_articles l
                WHERE l.article_key=a.article_key AND l.event_id=?)
            ORDER BY a.published_at DESC NULLS LAST, a.article_key
        ''', [event_id]),
    })
    for index, term in enumerate(terms):
        queries[f'title_search_{index}'] = ('''
            SELECT article_key, title, source, published_at FROM articles
            WHERE position(lower(?) IN lower(title)) > 0
            ORDER BY published_at DESC NULLS LAST, article_key
        ''', [term])
    return queries


def execute(connection, queries):
    return {name: logical_result(connection.execute(sql, params).fetchall())
            for name, (sql, params) in queries.items()}
