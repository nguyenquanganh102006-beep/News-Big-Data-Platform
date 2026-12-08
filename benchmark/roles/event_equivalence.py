"""Compare Gold semantics using member sets instead of generated event IDs."""
import json
from pathlib import Path
import duckdb


def semantic_snapshot(path, prefix):
    if prefix not in ('canonical_', 'provisional_'):
        raise ValueError('Unknown fixed event namespace')
    with duckdb.connect(str(Path(path)), read_only=True) as connection:
        def rows(table):
            cursor = connection.execute('SELECT * FROM '+prefix+table)
            names = [column[0] for column in cursor.description]
            return [dict(zip(names, row)) for row in cursor.fetchall()]
        events, links, reviews = rows('events'), rows('event_articles'), rows('match_reviews')
    members = {event['event_id']: [] for event in events}
    linked_keys = set()
    for link in links:
        if link['event_id'] not in members:
            raise ValueError('Link references missing event')
        if link['article_key'] in linked_keys:
            raise ValueError('Article assigned more than once')
        linked_keys.add(link['article_key'])
        members[link['event_id']].append(link['article_key'])
    identities = {event_id: tuple(sorted(keys)) for event_id, keys in members.items()}
    if any(not keys for keys in identities.values()):
        raise ValueError('Event has no members')
    if len(set(identities.values())) != len(identities):
        raise ValueError('Events have repeated member sets')

    def normalize(value):
        if isinstance(value, str):
            if value in identities:
                return {'event_members': list(identities[value])}
            # JSON columns arrive as strings. Preserve plain text otherwise.
            if value[:1] in ('{', '['):
                try:
                    return normalize(json.loads(value))
                except (ValueError, TypeError):
                    pass
        if isinstance(value, dict):
            return {key: normalize(item) for key, item in sorted(value.items())}
        if isinstance(value, (list, tuple)):
            return [normalize(item) for item in value]
        return value

    def stable(row, excluded):
        return {key: normalize(value) for key, value in sorted(row.items()) if key not in excluded}
    event_values = []
    for event in events:
        if event['article_count'] != len(identities[event['event_id']]):
            raise ValueError('Aggregate article count does not match members')
        value = stable(event, {'event_id', 'created_at', 'updated_at'})
        value['members'] = identities[event['event_id']]
        event_values.append(value)
    review_values = []
    for row in reviews:
        value = stable(row, {'review_id', 'created_at'})
        if row.get('article_key') and 'source_reference' in value:
            # Each adapter has its own physical Silver path. Article identity
            # and exact input_payload are compared; paths are provenance only.
            value['source_reference'] = {'article_key': row['article_key']}
        review_values.append(value)
    return {
        'events': sorted(event_values, key=lambda row: row['members']),
        'links': sorted((stable(row, {'assigned_at'}) for row in links), key=lambda row: row['article_key']),
        'reviews': sorted(review_values,
                          key=lambda row: (row.get('article_key') or '', row.get('input_fingerprint') or '',
                                           json.dumps(row, default=str, sort_keys=True))),
    }


def compare_gold(expected, actual, prefix):
    left, right = semantic_snapshot(expected, prefix), semantic_snapshot(actual, prefix)
    return {'passed': left == right, 'namespace': prefix,
            'compared': ['event members', 'all aggregate fields', 'assignment decisions and scores',
                         'matching reviews including reasons and input payload'],
            'ignored': ['generated event/review IDs', 'created_at', 'updated_at', 'assigned_at',
                        'physical source_reference path for keyed reviews'],
            'counts': {key: {'expected': len(left[key]), 'actual': len(right[key])} for key in left},
            'different_sections': [key for key in left if left[key] != right[key]],
            'differences': {key: {'expected': left[key], 'actual': right[key]}
                            for key in left if left[key] != right[key]}}
