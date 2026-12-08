"""Independent transport-bypass control for a completed business smoke."""
import argparse,json,sys,time,shutil
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(Path(__file__).parent)]
import polars as pl
from experiment import current,digest,core_fingerprint
from a2.config import atomic_json
from a2.state import CORE,observed_at,signature
from streaming.message import normalize_article
from streaming.pipeline import clean_article
from a2.processing import prepare
from config import EXTRACT_SCHEMA


def run(trial_path,work_root=None):
    trial=Path(trial_path).resolve()
    if not trial.is_relative_to((ROOT/'data_artifacts/architecture_benchmark').resolve()):raise ValueError('Not an isolated trial')
    from artifact_io import hydrate_evidence
    hydrate_evidence(trial)
    experiment=trial.parents[1]
    result=json.loads((trial/'result.json').read_text(encoding='utf-8'))
    if result['status']!='passed':raise ValueError('Failed transport trials cannot become reference controls')
    if result['core_sha256']!=core_fingerprint():raise ValueError('Business code changed')
    annotations=None
    if result.get('manual_review_overrides'):
        from auxiliary import activate_frozen
        annotations=activate_frozen(experiment)
    dataset=experiment/'datasets'/result['workload']
    meta=json.loads((dataset/'manifest.json').read_text(encoding='utf-8'))
    path=dataset/'raw.parquet'
    expected_hash=result.get('dataset_sha256',meta['raw_sha256'])
    assert digest(path)==expected_hash
    validation_file=dataset/'input_validation.json'
    validation=json.loads(validation_file.read_text()) if validation_file.exists() else None
    known_invalid={item['row']:item for item in validation['invalid_records']} if validation else {}
    records=[];observed_invalid=[]
    for index,raw in enumerate(pl.read_parquet(path).iter_rows(named=True)):
        observed=observed_at(raw,{'bronze_reference':'frozen-catalog-raw-fields/'+result['workload']})
        try:row=clean_article(normalize_article(raw))
        except (ValueError,TypeError) as error:
            assert index in known_invalid,('Unexpected invalid input',index,str(error))
            assert str(error)==known_invalid[index]['error'],('Invalid-input reason changed',index)
            observed_invalid.append(index)
            continue
        assert index not in known_invalid,('Previously invalid input now parses',index)
        row={k:row.get(k) for k in (*CORE,'article_key','normalized_url','language')}
        row['pub_date']=row['pub_date'].isoformat();row['content']=row.get('content') or ''
        row['_bronze_observed_at']=observed.isoformat() if observed else None
        row['_body_observed_at']=row['_bronze_observed_at'] if row['content'] else None
        row['input_fingerprint']=signature(row)
        records.append(row)
    assert set(observed_invalid)==set(known_invalid)
    start=time.perf_counter()
    directory=trial/'direct_reference'
    if work_root:
        work=Path(work_root).resolve()
        assert work.is_relative_to(Path('/work')), 'Use an isolated Linux work volume'
        directory=work/experiment.name/'direct_references'/trial.name
    # State.frame() materializes journal rows ORDER BY article_key. Match that
    # input-order contract before TF-IDF fitting: sparse floating reductions
    # can otherwise differ by ~1e-14 and alter downstream payload hashes even
    # when every duplicate/classification decision is identical. No rounding.
    frame=pl.DataFrame(records,infer_schema_length=None).sort('article_key');del records
    independent,_=prepare(frame,directory,annotations=annotations,enrich=False)
    del frame
    actual=pl.read_parquet(trial/'silver/catalog.parquet')
    columns=['article_key','accident_label','filter_reason','filter_evidence','is_duplicate','duplicate_of_article_key',*EXTRACT_SCHEMA]
    from processor_check import compare
    comparison=compare(independent.select(columns),actual.select(columns))
    report=dict(passed=comparison['passed'],transport_bypassed=True,rows=independent.height,fields=columns,
                differences=comparison['differences'],different_rows=comparison['different_rows'],
                known_invalid_rows_checked=len(observed_invalid),duration_seconds=time.perf_counter()-start,
                input_order_contract='article_key ascending, matching a2.state.State.frame SQL materialization',
                limitation='Checks broker/journal normalization and shared business equivalence, not independent human NLP ground truth.')
    if work_root:
        target=trial/'direct_reference';target.mkdir(exist_ok=True)
        shutil.copy2(directory/'catalog.parquet',target/'catalog.parquet')
    report['legacy_result_missing_explicit_dataset_hash']='dataset_sha256' not in result
    atomic_json(trial/'direct_reference_validation.json',report)
    print(json.dumps(report,ensure_ascii=False),flush=True)
    assert report['passed'],'Independent transport-bypass output differs'


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('trial');parser.add_argument('--work-root')
    args=parser.parse_args();run(args.trial,args.work_root)
