"""Actual private CouchDB full-fact and immutable-publication functional gates."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path, PurePosixPath
import sys
from urllib.error import HTTPError
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / 'src'), str(Path(__file__).parent)]
from a2.config import atomic_json
from checked_trial import load_checked
from experiment import current, core_fingerprint, digest, freeze_harness
from serving_couchdb import Client, stage, validate, publish, read_current
from serving_fixture_cases import synthetic_fixture


def synthetic(target, client):
    directory = synthetic_fixture(target)
    database = 'role_p3_' + uuid4().hex
    client.create(database)
    first = uuid4().hex
    stage(directory, client, database, first)
    revision = publish(directory, client, database, first)['rev']
    # A separate HTTP client pins the committed current generation.
    reader = Client()
    assert read_current(reader, database)['generation'] == first
    validate(directory, reader, database, first)
    second = uuid4().hex
    stage(directory, client, database, second)
    publish(directory, client, database, second, revision)
    try:
        publish(directory, client, database, first, revision)
    except HTTPError as error:
        assert error.code == 409
    else:
        raise AssertionError('Stale generation publication overwrote current')
    before = read_current(reader, database)
    # Real CouchDB bulk partial failure: one conflict and one successful write.
    # The request's HTTP success is deliberately insufficient to publish facts.
    incomplete = uuid4().hex
    existing = {'_id': 'partial-conflict:' + incomplete, 'value': 'old'}
    client.put(database, existing)
    fresh = {'_id': 'row:' + incomplete + ':partial:000000000000',
             'kind': 'incomplete', 'generation': incomplete}
    replies = client.bulk(database, [existing, fresh])
    assert len(replies) == 2 and replies[0].get('error') == 'conflict' and replies[1].get('ok')
    assert reader.get(database, fresh['_id'])['generation'] == incomplete
    try:
        publish(directory, client, database, incomplete, before['_rev'])
    except HTTPError as error:
        assert error.code == 404
    else:
        raise AssertionError('Incomplete generation published')
    assert read_current(reader, database) == before
    # A reader pinned before the swap can still read its complete old generation.
    validate(directory, reader, database, first)
    return {'database': database, 'separate_reader': True, 'stale_publication_rejected': True,
            'bulk_partial_failure_observed': True, 'incomplete_generation_hidden': True,
            'old_generation_still_readable': True}


def run(args):
    experiment = current(args.experiment).resolve()
    assert Path(args.origin).name == args.origin
    source = json.loads((experiment / 'checkpoints.json').read_text())['core_sha256']
    assert core_fingerprint() == source
    primary = load_checked(experiment / 'runs' / args.origin, source)
    fixture = experiment / 'serving_fixtures' / args.origin
    prepared = json.loads((fixture / 'fixture_validation.json').read_text())
    assert prepared['status'] == 'passed' and prepared['core_sha256'] == source
    assert prepared['dataset_sha256'] == primary['dataset_sha256']
    assert PurePosixPath(prepared['origin_trial'].replace('\\', '/')).name == args.origin
    archive = json.loads((experiment / 'runs' / args.origin / 'artifact_archive.json').read_text())
    assert prepared['primary_archive_sha256'] == archive['sha256']
    name = 'P3-couchdb-facts-' + datetime.now(timezone.utc).strftime('%H%M%S') + '-' + uuid4().hex[:6]
    target = experiment / 'serving_checks' / name
    target.mkdir(parents=True, exist_ok=False)
    pointer = ROOT / 'data_artifacts/dashboard_current.json'
    pointer_sha = digest(pointer)
    report = {'trial_id': name, 'status': 'running', 'candidate': 'couchdb-document-fact-control',
        'core_sha256': source, 'origin_trial': args.origin, 'dataset_sha256': primary['dataset_sha256'],
        'fixture_validation_sha256': digest(fixture / 'fixture_validation.json'), 'modes': {},
        'harness_sha256': freeze_harness(target),
        'scope': 'Full tagged typed document facts and immutable-generation CAS functional gates; source views materialized; not native SQL aggregation, live writer, N5, W6 or crash durability'}
    atomic_json(target / 'couchdb_validation.json', report)
    try:
        client = Client()
        runtime = client.request('GET', '/')
        assert runtime['version'] == '3.4.2'
        report['runtime'] = runtime
        report['synthetic'] = synthetic(target, client)
        for mode in ('canonical', 'provisional'):
            directory = fixture / mode
            assert digest(directory / 'manifest.json') == prepared['modes'][mode]['manifest_sha256']
            database = 'role_p3_' + uuid4().hex
            client.create(database)
            generation = uuid4().hex
            proof = stage(directory, client, database, generation)
            publish(directory, client, database, generation)
            reader = Client()
            assert read_current(reader, database)['generation'] == generation
            validate(directory, reader, database, generation)
            report['modes'][mode] = dict(proof, database=database)
            atomic_json(target / 'couchdb_validation.json', report)
        report['status'] = 'passed'
    except BaseException as error:
        report.update(status='failed', error=repr(error))
        raise
    finally:
        report['business_source_unchanged'] = core_fingerprint() == source
        report['production_pointer_unchanged'] = digest(pointer) == pointer_sha
        if not report['business_source_unchanged'] or not report['production_pointer_unchanged']:
            report['status'] = 'invalid'
        report['finished_at'] = datetime.now(timezone.utc).isoformat()
        atomic_json(target / 'couchdb_validation.json', report)
    assert report['status'] == 'passed'
    print(json.dumps({'report': str(target / 'couchdb_validation.json'), 'status': report['status']}), flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment', required=True)
    parser.add_argument('--origin', required=True)
    run(parser.parse_args())
