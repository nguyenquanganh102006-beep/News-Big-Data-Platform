"""Freeze experiment inputs and inspect progress without touching production."""
import argparse
from collections import defaultdict
from datetime import datetime,timezone
import hashlib,json,os,platform,random,shutil,subprocess,sys,zipfile
from pathlib import Path

ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/'src'))
import polars as pl
from a2.config import atomic_json

HOME=ROOT/'data_artifacts/architecture_benchmark'
RAW_FIELDS=('source','title','description','content','link','pub_date','crawled_at','collected_at','system_created_at','_body_observed_at','_bronze_observed_at')


def digest(path):
    value=hashlib.sha256()
    with Path(path).open('rb') as stream:
        for chunk in iter(lambda:stream.read(1024*1024),b''):value.update(chunk)
    return value.hexdigest()


def command(args):
    result=subprocess.run(args,cwd=ROOT,capture_output=True,encoding='utf-8',errors='replace',timeout=60)
    return dict(exit_code=result.returncode,stdout=result.stdout,stderr=result.stderr)


def core_files():
    return sorted(p for p in (ROOT/'src').rglob('*') if p.is_file() and p.suffix in ('.py','.json') and '__pycache__' not in p.parts and '.egg-info' not in str(p))


def core_fingerprint():
    return hashlib.sha256(json.dumps({p.relative_to(ROOT).as_posix():digest(p) for p in core_files()},sort_keys=True).encode()).hexdigest()


def freeze_harness(trial):
    destination=Path(trial)/'harness_source';destination.mkdir(exist_ok=True)
    hashes={}
    for path in Path(__file__).parent.iterdir():
        if path.is_file() and (path.suffix in ('.py','.yaml','.txt','.md') or path.name=='Dockerfile'):
            shutil.copy2(path,destination/path.name);hashes[path.name]=digest(path)
    return hashes


def initialize(name=None):
    name=name or datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    if not name.replace('-','').replace('_','').isalnum():raise ValueError('Invalid experiment name')
    directory=HOME/name;directory.mkdir(parents=True,exist_ok=False)
    atomic_json(HOME/'current.json',{'experiment':name,'path':str(directory)})
    print(f'[P0] freezing {name}',flush=True)
    for file in ('protocol.yaml','inventory.yaml'):
        shutil.copy2(Path(__file__).with_name(file),directory/file)
    pointer=ROOT/'data_artifacts/dashboard_current.json'
    manifest=json.loads(pointer.read_text(encoding='utf-8'))
    generation=ROOT/'data_artifacts'/manifest['path']
    if not generation.resolve().is_relative_to((ROOT/'data_artifacts/dashboard_snapshots').resolve()):raise ValueError('Invalid snapshot')
    shutil.copy2(pointer,directory/'production_pointer.json')
    shutil.copy2(generation/'manifest.json',directory/'source_manifest.json')
    # No hardlinks: a frozen copy cannot be changed by a future source writer.
    reference=directory/'datasets/reference_catalog.parquet';reference.parent.mkdir()
    shutil.copy2(generation/'articles.parquet',reference)
    refs=[dict(path=str(p),bytes=p.stat().st_size,sha256=digest(p)) for p in [reference]]
    source_hashes={p.relative_to(ROOT).as_posix():digest(p) for p in core_files()}
    atomic_json(directory/'source_hashes.json',source_hashes)
    with zipfile.ZipFile(directory/'source_code.zip','w',zipfile.ZIP_DEFLATED) as archive:
        for relative in source_hashes:archive.write(ROOT/relative,relative)
        for relative in ('pyproject.toml','compose.yaml','plan/benchmark_kien_truc_theo_vai_tro.md'):
            archive.write(ROOT/relative,relative)
    git=command(['git','rev-parse','HEAD'])
    diff=command(['git','diff','--binary','HEAD'])
    (directory/'worktree.patch').write_text(diff['stdout'],encoding='utf-8')
    freeze=command([sys.executable,'-m','pip','freeze'])
    (directory/'dependencies.txt').write_text(freeze['stdout'],encoding='utf-8')
    environment=dict(started_at=datetime.now(timezone.utc).isoformat(),python=sys.version,platform=platform.platform(),
                     git_commit=git['stdout'].strip(),git_status=command(['git','status','--porcelain']),
                     core_sha256=core_fingerprint(),source_archive_sha256=digest(directory/'source_code.zip'),
                     disk=shutil.disk_usage(ROOT)._asdict(),docker=command(['docker','info','--format','{{json .}}']),
                     processes='External workloads are not terminated; record resource samples during each trial.',
                     env={key:os.environ.get(key) for key in ('POLARS_MAX_THREADS','OMP_NUM_THREADS','PYTHONUTF8')})
    # Docker info does not include account credentials; do not collect arbitrary env.
    atomic_json(directory/'environment.json',environment)
    atomic_json(directory/'dataset_manifest.json',dict(source_snapshot=manifest['path'],reference=refs[0],
         source_pointer_sha256=digest(pointer),source_row_count=manifest['articles'],input_kind='raw fields replayed from a provenance-bearing saved catalog; not a new Bronze crawl',
         raw_fields=list(RAW_FIELDS),model_and_enrichment_policy='No network/body fetch in measured replay; existing saved content is input. Derived scope/extraction is excluded from incoming messages.'))
    atomic_json(directory/'checkpoints.json',dict(phase='frozen',experiment=name,core_sha256=environment['core_sha256'],trials={}))
    print(json.dumps({'experiment':str(directory),'reference_bytes':reference.stat().st_size,'core_sha256':environment['core_sha256']}),flush=True)
    return directory


def current(path=None):
    directory=Path(path) if path else Path(json.loads((HOME/'current.json').read_text(encoding='utf-8'))['path'])
    if not directory.resolve().is_relative_to(HOME.resolve()):raise ValueError('Experiment outside isolated root')
    return directory


def sample_keys(frame,size,seed):
    """Deterministic enriched smoke; main sampling must retain reported strata."""
    if size<=0 or size>frame.height:raise ValueError('Requested sample size outside available rows')
    rng=random.Random(seed);selected=[];remaining=size
    targets={'accident':size//5,'uncertain':size*2//5}
    for label,target in targets.items():
        group=frame.filter(pl.col('accident_label')==label)['article_key'].to_list()
        rng.shuffle(group);take=group[:target];selected.extend(take);remaining-=len(take)
    seen=set(selected)
    rest=[key for key in frame['article_key'] if key not in seen];rng.shuffle(rest)
    selected.extend(rest[:remaining])
    return selected


def representative_keys(frame,size,seed):
    """Proportional language/label strata; no accident enrichment."""
    if size<=0 or size>frame.height:raise ValueError('Requested sample size outside available rows')
    rng=random.Random(seed)
    groups=frame.partition_by(['language','accident_label'],as_dict=True)
    quotas={key:int(size*part.height/frame.height) for key,part in groups.items()}
    order=sorted(groups,key=lambda key:(-(size*groups[key].height/frame.height-quotas[key]),str(key)))
    for key in order[:size-sum(quotas.values())]:quotas[key]+=1
    selected=[]
    for key in sorted(groups,key=str):
        keys=groups[key]['article_key'].to_list();rng.shuffle(keys);selected.extend(keys[:quotas[key]])
    return selected


def prepare_datasets(directory,size=500,seed=20261201,mode='diagnostic'):
    directory=current(directory)
    manifest=json.loads((directory/'dataset_manifest.json').read_text(encoding='utf-8'))
    path=Path(manifest['reference']['path'])
    if digest(path)!=manifest['reference']['sha256']:raise ValueError('Frozen reference changed')
    index=pl.read_parquet(path,columns=['article_key','language','accident_label','source','pub_date'])
    if index['article_key'].n_unique()!=index.height:raise ValueError('Repeated source keys')
    undated=index.filter(pl.col('pub_date').is_null())
    # Valid-business smoke excludes undated records explicitly; retain them in
    # frozen history and a separate invalid-input fixture, never erase them.
    if undated.height:undated.write_parquet(directory/'datasets/undated_input_index.parquet')
    index=index.filter(pl.col('pub_date').is_not_null())
    keys=representative_keys(index,size,seed) if mode=='representative' else sample_keys(index,size,seed)
    reference=pl.scan_parquet(path).filter(pl.col('article_key').is_in(keys)).collect()
    reference=reference.sort(['pub_date','article_key'],nulls_last=True)
    dataset_id=(f'W1-{size}-s{seed}-representative-v1' if mode=='representative' else
                f'W0-{size}-s{seed}-dated-v1' if size<=500 else f'sample-{size}-s{seed}-dated-v1')
    target=directory/'datasets'/dataset_id;target.mkdir(exist_ok=False)
    reference.write_parquet(target/'reference.parquet')
    available=[c for c in RAW_FIELDS if c in reference.columns]
    raw=reference.select(available)
    raw=raw.with_columns([pl.col(c).cast(pl.String) for c in ('pub_date','crawled_at','collected_at','system_created_at','_body_observed_at','_bronze_observed_at') if c in raw.columns])
    raw.write_parquet(target/'raw.parquet')
    raw_keys=[];invalid=[]
    from streaming.message import normalize_article
    from streaming.pipeline import clean_article
    for row in raw.iter_rows(named=True):
        try:
            value=clean_article(normalize_article(row));raw_keys.append(value['article_key'])
        except (ValueError,TypeError) as error:invalid.append(dict(link=row.get('link'),error=str(error)))
    expected=reference['article_key'].to_list()
    if invalid or raw_keys!=expected:
        atomic_json(target/'identity_errors.json',dict(invalid=invalid,key_mismatches=[dict(expected=a,actual=b) for a,b in zip(expected,raw_keys) if a!=b]))
        raise ValueError('Raw replay does not reproduce saved article identity')
    info=dict(id=dataset_id,rows=raw.height,seed=seed,input_kind=manifest['input_kind'],raw_path=str(target/'raw.parquet'),
              raw_sha256=digest(target/'raw.parquet'),reference_path=str(target/'reference.parquet'),reference_sha256=digest(target/'reference.parquet'),
              labels=reference.group_by('accident_label','language').len().to_dicts(),sources=reference['source'].n_unique(),
              date_min=str(reference['pub_date'].min()),date_max=str(reference['pub_date'].max()),identity_matches=True,
              sampling='Fixed seed; minimum targets 20% accident and 40% uncertain, remainder uniform without replacement. Diagnostic smoke, not a production-distribution throughput sample.',
              raw_derived_columns_excluded=True)
    info['excluded_undated_from_valid_smoke']=undated.height
    if mode=='representative':info['sampling']='Proportional language/label strata (largest-remainder allocation), seeded uniform without replacement within strata; no accident enrichment.'
    atomic_json(target/'manifest.json',info)
    print(json.dumps(info,ensure_ascii=False),flush=True)
    checkpoint=json.loads((directory/'checkpoints.json').read_text(encoding='utf-8'));checkpoint.update(phase='dataset_ready',dataset=dataset_id)
    atomic_json(directory/'checkpoints.json',checkpoint)


def main():
    parser=argparse.ArgumentParser(description=__doc__);sub=parser.add_subparsers(dest='action',required=True)
    create=sub.add_parser('init');create.add_argument('--name')
    dataset=sub.add_parser('dataset');dataset.add_argument('--experiment');dataset.add_argument('--size',type=int,default=500)
    dataset.add_argument('--seed',type=int,default=20261201)
    dataset.add_argument('--mode',choices=['diagnostic','representative'],default='diagnostic')
    show=sub.add_parser('status');show.add_argument('--experiment')
    args=parser.parse_args()
    if args.action=='init':initialize(args.name)
    elif args.action=='dataset':prepare_datasets(args.experiment,args.size,args.seed,args.mode)
    else:print((current(args.experiment)/'checkpoints.json').read_text(encoding='utf-8'))

if __name__=='__main__':main()
