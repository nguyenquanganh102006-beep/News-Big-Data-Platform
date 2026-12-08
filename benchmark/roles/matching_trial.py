"""W4 matching-only probe on frozen qualified Silver, not a Bronze replay."""
import argparse,json,sys,time
from datetime import datetime,timezone
from pathlib import Path
from uuid import uuid4
ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(Path(__file__).parent)]
import polars as pl
from a2.config import atomic_json
from a2.projection import canonical_projection,stream_projection
from artifact_io import export_evidence
from auxiliary import activate_frozen
from baseline import Resources,validate_outputs
from experiment import current,core_fingerprint,digest,freeze_harness


def run(args):
    experiment=current(args.experiment)
    frozen=json.loads((experiment/'checkpoints.json').read_text())
    assert core_fingerprint()==frozen['core_sha256']
    activate_frozen(experiment)
    dataset=experiment/'datasets'/args.dataset
    metadata=json.loads((dataset/'manifest.json').read_text())
    assert metadata['kind']=='W4' and metadata['ready']
    assert digest(dataset/'reference.parquet')==metadata['reference_sha256']
    catalog=pl.read_parquet(dataset/'reference.parquet')
    assert catalog.height==metadata['rows'] and catalog['article_key'].n_unique()==catalog.height
    assert catalog.filter((pl.col('accident_label')!='accident') | pl.col('is_duplicate')).is_empty()
    name='P0-matching-'+datetime.now(timezone.utc).strftime('%H%M%S')+'-'+uuid4().hex[:6]
    work=Path('/work')/experiment.name/name;work.mkdir(parents=True)
    target=experiment/'matching_checks'/name
    report={'id':name,'status':'running','profile':'matching-only-frozen-Silver','workload':metadata['id'],
            'input_rows':catalog.height,'reference_sha256':metadata['reference_sha256'],
            'source_sha256':frozen['core_sha256'],'cache_profile':args.cache_profile,
            'repetition':args.repetition,'ranking_eligible':False,
            'scope':'No Kafka, normalization, filter/extraction or dashboard publish in these timers',
            'mode_order':[args.first_mode,'stream' if args.first_mode=='batch' else 'batch'],
            'harness_sha256':freeze_harness(work)}
    original=ROOT/'data_artifacts/dashboard_current.json';original_hash=digest(original)
    paths={}
    for source in catalog['source'].unique():
        path=work/'silver'/f'{source}.parquet';path.parent.mkdir(exist_ok=True)
        catalog.filter(pl.col('source')==source).write_parquet(path);paths[source]=path
    resources=Resources()
    try:
        if args.cache_profile=='warm':
            from config import MatchConfig
            from events.similarity import TextModel
            started=time.perf_counter()
            TextModel(['__engine_warmup_not_an_input_article__'],semantic_model=MatchConfig().semantic_model,
                      cache_dir=str(ROOT/'data/models/fastembed'))
            report['encoder_warmup_seconds']=time.perf_counter()-started
        report['timings_seconds']={};report['stats']={}
        with resources:
            for mode in report['mode_order']:
                started=time.perf_counter()
                if mode=='batch':stats=canonical_projection(paths,work/'canonical.duckdb')
                else:stats=stream_projection(paths,catalog,work/'provisional.duckdb')
                report['timings_seconds'][mode]=time.perf_counter()-started
                report['stats'][mode]=stats
            report['correctness']=validate_outputs(catalog,catalog['article_key'].to_list(),
                                                   work/'canonical.duckdb',work/'provisional.duckdb')
        report['status']='passed'
    except BaseException as error:
        report.update(status='failed',error=repr(error));raise
    finally:
        report['production_pointer_unchanged']=digest(original)==original_hash
        report['business_source_unchanged']=core_fingerprint()==frozen['core_sha256']
        if not report['production_pointer_unchanged'] or not report['business_source_unchanged']:report['status']='invalid'
        report['cache_note']='Encoder/dense cache is shared within this process. The second mode may reuse vectors from the first; mode order is recorded, not treated as an isolated speed comparison.'
        atomic_json(work/'resources.json',resources.rows)
        atomic_json(work/'matching_validation.json',report)
        export_evidence(work,target)
        print(json.dumps({'id':name,'status':report['status'],'timings':report.get('timings_seconds')}),flush=True)
        if report['status']=='invalid':
            raise RuntimeError('Matching gate invalidated by changed production pointer or business code; inspect matching_validation.json')


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment',required=True)
    parser.add_argument('--dataset',default='W4-3228-s20261201-frozen-v1')
    parser.add_argument('--cache-profile',choices=['cold','warm'],default='cold')
    parser.add_argument('--first-mode',choices=['stream','batch'],default='stream')
    parser.add_argument('--repetition',type=int,default=0)
    run(parser.parse_args())
