"""Private CouchDB typed facts with immutable generations and a CAS read pointer.

This is a document staging adapter, not a replacement for the live Gold writer.
Bulk document requests are NOT transactions. An incomplete generation remains
unpublished; readers pin one generation through the single current document.
"""
import base64
import hashlib
import json
from pathlib import Path
import re
from urllib.error import HTTPError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen

from serving_snapshot import canonical, load_object, row_digest


class Client:
    def __init__(self):
        self.base = 'http://serving-couchdb:5984'
        self.auth = 'Basic ' + base64.b64encode(
            b'role_serving:role_benchmark_local_only').decode('ascii')

    def request(self, method, path, body=None):
        if not path.startswith('/') or path.startswith('//'):
            raise ValueError('Expected private CouchDB API path')
        data = None if body is None else canonical(body).encode('utf-8')
        request = Request(self.base + path, data=data, method=method,
            headers={'Authorization': self.auth, 'Accept': 'application/json',
                     'Content-Type': 'application/json'})
        with urlopen(request, timeout=120) as response:
            # HTTP success alone does not imply every bulk document succeeded.
            return json.loads(response.read())

    def create(self, database):
        check_database(database)
        result = self.request('PUT', '/' + database + '?q=1&n=1')
        assert result.get('ok') is True

    def get(self, database, document):
        check_database(database)
        return self.request('GET', '/' + database + '/' + quote(document, safe=''))

    def put(self, database, document):
        check_database(database)
        return self.request('PUT', '/' + database + '/' + quote(document['_id'], safe=''), document)

    def bulk(self, database, documents):
        check_database(database)
        return self.request('POST', '/' + database + '/_bulk_docs', {'docs': documents})

    def rows(self, database, generation):
        check_database(database); check_generation(generation)
        prefix = 'row:' + generation + ':'
        query = urlencode({'include_docs': 'true', 'startkey': canonical(prefix),
                           'endkey': canonical(prefix + '\ufff0')})
        value = self.request('GET', '/' + database + '/_all_docs?' + query)
        return [item['doc'] for item in value['rows']]


def check_database(value):
    if not re.fullmatch(r'role_p3_[0-9a-f]{32}', value):
        raise ValueError('Only private per-trial CouchDB databases are allowed')


def check_generation(value):
    if not re.fullmatch(r'[0-9a-f]{32}', value):
        raise ValueError('Invalid immutable generation')


def fixture(directory):
    directory = Path(directory)
    manifest = json.loads((directory / 'manifest.json').read_text(encoding='utf-8'))
    if manifest['version'] != 1 or manifest['namespace'] not in ('canonical_', 'provisional_'):
        raise ValueError('Unsupported document fixture')
    names = [spec['name'] for spec in manifest['objects']]
    if not names or len(set(names)) != len(names):
        raise ValueError('Missing or duplicate document collections')
    payloads = []
    for spec in manifest['objects']:
        if not re.fullmatch(r'[a-z][a-z0-9_]*', spec['name']) or not spec['name'].startswith(manifest['namespace']):
            raise ValueError('Unsafe document collection')
        columns = [column['name'] for column in spec['columns']]
        if not columns or len(set(columns)) != len(columns):
            raise ValueError('Missing or duplicate document fields')
        payloads.append(load_object(directory, spec))
    return manifest, payloads


def manifest_hash(manifest):
    return hashlib.sha256(canonical(manifest).encode('utf-8')).hexdigest()


def stage(directory, client, database, generation):
    check_database(database); check_generation(generation)
    # Fail before any write if any payload is malformed or changed.
    manifest, payloads = fixture(directory)
    batch = []

    def flush():
        if not batch:
            return
        replies = client.bulk(database, batch)
        expected = {doc['_id'] for doc in batch}
        if (len(replies) != len(batch) or {item.get('id') for item in replies} != expected
                or any(not item.get('ok') or item.get('error') for item in replies)):
            raise ValueError('CouchDB bulk write incomplete; generation must remain unpublished')
        batch.clear()

    for spec, rows in zip(manifest['objects'], payloads):
        columns = [column['name'] for column in spec['columns']]
        for ordinal, row in enumerate(rows):
            batch.append({'_id': f'row:{generation}:{spec["name"]}:{ordinal:012d}',
                'kind': 'fact', 'generation': generation, 'object': spec['name'],
                'ordinal': ordinal, 'values': dict(zip(columns, row))})
            if len(batch) == 250:
                flush()
    flush()
    result = client.put(database, {'_id': 'manifest:' + generation, 'generation': generation,
        'manifest': manifest, 'manifest_sha256': manifest_hash(manifest)})
    assert result.get('ok') is True
    return validate(directory, client, database, generation)


def validate(directory, client, database, generation):
    check_database(database); check_generation(generation)
    manifest, _ = fixture(directory)
    stored = client.get(database, 'manifest:' + generation)
    if (stored['manifest'] != manifest or stored['generation'] != generation
            or stored['manifest_sha256'] != manifest_hash(manifest)):
        raise ValueError('CouchDB generation manifest differs')
    expected = {spec['name']: spec for spec in manifest['objects']}
    grouped = {name: [] for name in expected}
    ordinals = {name: set() for name in expected}
    for document in client.rows(database, generation):
        name = document['object']
        if name not in expected or document['generation'] != generation or document['kind'] != 'fact':
            raise ValueError('Unexpected document in generation')
        spec = expected[name]; ordinal = document['ordinal']
        if (type(ordinal) is not int or not 0 <= ordinal < spec['rows']
                or ordinal in ordinals[name]
                or document['_id'] != f'row:{generation}:{name}:{ordinal:012d}'):
            raise ValueError('Duplicate or invalid document identity')
        columns = [column['name'] for column in spec['columns']]
        if set(document['values']) != set(columns):
            raise ValueError('Document fields differ')
        grouped[name].append([document['values'][column] for column in columns])
        ordinals[name].add(ordinal)
    for name, spec in expected.items():
        if (len(grouped[name]) != spec['rows']
                or row_digest(spec['columns'], grouped[name]) != spec['logical_sha256']):
            raise ValueError('CouchDB logical facts differ: ' + name)
    return {'status': 'passed', 'generation': generation,
            'manifest_sha256': manifest_hash(manifest),
            'objects': {name: len(rows) for name, rows in grouped.items()},
            'scope': 'Tagged typed document facts; source views materialized; no native numeric aggregation/live writer/performance claim'}


def publish(directory, client, database, generation, expected_revision=None):
    # Recheck stored facts, not a caller-supplied "validated" flag.
    proof = validate(directory, client, database, generation)
    document = {'_id': 'current', 'generation': generation,
                'manifest_sha256': proof['manifest_sha256']}
    if expected_revision is not None:
        document['_rev'] = expected_revision
    result = client.put(database, document)
    assert result.get('ok') is True
    return result


def read_current(client, database):
    value = client.get(database, 'current')
    check_generation(value['generation'])
    stored = client.get(database, 'manifest:' + value['generation'])
    if (stored['generation'] != value['generation']
            or stored['manifest_sha256'] != value['manifest_sha256']
            or manifest_hash(stored['manifest']) != value['manifest_sha256']):
        raise ValueError('Published document pointer differs from its generation')
    return value
