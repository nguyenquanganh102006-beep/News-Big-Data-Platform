"""Check serving facts in the last private Runtime snapshot, not only counts."""
import json,os,shutil,sys
from pathlib import Path
from uuid import uuid4
ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(Path(__file__).parent)]
import duckdb
from experiment import digest
from a2.config import atomic_json
from dashboard.data import read_dashboard_database
from dashboard.bilingual import selected_value


def source_path(path):
    return Path('\\\\?\\'+str(path.resolve())) if os.name=='nt' else path


def verified_snapshot(source, alias):
    files = ('gold/batch/canonical.duckdb','gold/streaming/provisional.duckdb')
    expected = {name:digest(source_path(source/name)) for name in files}
    def valid(folder):
        return all((folder/name).is_file() and digest(folder/name)==checksum
                   for name,checksum in expected.items())
    if alias.is_symlink() or alias.resolve()!=alias or (alias.exists() and not alias.is_dir()):
        raise ValueError("Unsafe inspection directory")
    if not valid(alias):
        token = uuid4().hex[:12]
        staging = alias.with_name("staging-"+token)
        shutil.copytree(source_path(source),staging)
        if not valid(staging):
            raise ValueError("Incomplete inspection snapshot")
        if alias.exists():
            alias.rename(alias.with_name("incomplete-"+token))
        staging.rename(alias)
    return expected


def run(trial):
    trial=Path(trial).resolve();experiment=trial.parents[1]
    from artifact_io import hydrate_evidence
    hydrate_evidence(trial)
    archive=trial/'ui' if (trial/'ui/dashboard_current.json').exists() else trial/'data_artifacts'
    pointer=json.loads((archive/'dashboard_current.json').read_text(encoding='utf-8'))
    source=archive/pointer['path']
    # Keep the Windows inspection alias below MAX_PATH; Linux measurement
    # artifacts remain untouched. Verify copies instead of rewriting source DBs.
    alias=experiment/'serving_checks'/trial.name
    alias.parent.mkdir(exist_ok=True)
    checksums=verified_snapshot(source,alias)
    filename=Path('gold/batch/canonical.duckdb')
    snapshot=read_dashboard_database(alias/filename)
    with duckdb.connect(str(alias/filename),read_only=True) as db:
        expected=sum(selected_value(json.loads(row[0]),'country') is not None for row in db.execute('SELECT aggregation_evidence FROM canonical_events').fetchall())
    actual=int(snapshot['events'].country.notna().sum())
    report=dict(passed=expected==actual,expected_known_country=expected,dashboard_known_country=actual,
                events=len(snapshot['events']),inspection_alias=str(alias),
                inspection_alias_relative_to_experiment=alias.relative_to(experiment).as_posix(),
                source_copy_verified=True,verified_files=checksums)
    atomic_json(trial/'geography_serving_probe.json',report)
    print(json.dumps(report),flush=True)
    assert report['passed'],'Native A2 serving loses geography facts'


if __name__=='__main__':run(sys.argv[1])
