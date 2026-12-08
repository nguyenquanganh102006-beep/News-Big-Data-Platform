"""Freeze and verify model/review inputs separately from business source files."""
from dataclasses import asdict
import json,shutil,sys
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(Path(__file__).parent)]
from experiment import current,digest
from a2.config import atomic_json


def freeze(directory):
    directory=current(directory);destination=directory/'auxiliary';destination.mkdir(exist_ok=True)
    manifest=dict(review=None,models=[],matching={})
    import a2.processing as processing
    if processing.REVIEW.exists():
        target=destination/'review_annotations.parquet';shutil.copy2(processing.REVIEW,target)
        manifest['review']=dict(file='auxiliary/review_annotations.parquet',sha256=digest(target),source=str(processing.REVIEW))
    cache=ROOT/'data/models/fastembed'
    for file in sorted(cache.rglob('*')):
        if file.is_file() and file.suffix in ('.json','.onnx') and '.locks' not in file.parts:
            manifest['models'].append(dict(path=file.relative_to(cache).as_posix(),sha256=digest(file),bytes=file.stat().st_size))
    from config import MatchConfig
    manifest['matching']=asdict(MatchConfig())
    manifest['processing_version']=processing.version()
    manifest['policy']='Frozen review overrides applied only on matching input fingerprint; no network enrichment; cached model files verified before trial.'
    atomic_json(directory/'auxiliary_manifest.json',manifest)
    print(json.dumps(dict(model_files=len(manifest['models']),review=bool(manifest['review']),processing_version=manifest['processing_version'])),flush=True)


def activate_frozen(directory):
    manifest=json.loads((directory/'auxiliary_manifest.json').read_text(encoding='utf-8'))
    import a2.processing as processing
    if manifest['review']:
        path=directory/manifest['review']['file']
        if digest(path)!=manifest['review']['sha256']:raise ValueError('Frozen review metadata changed')
        processing.REVIEW=path
    else:
        processing.REVIEW=directory/'auxiliary/no_review_annotations.parquet'
    for item in manifest['models']:
        if digest(ROOT/'data/models/fastembed'/item['path'])!=item['sha256']:raise ValueError('Embedding model files changed')
    if processing.version()!=manifest['processing_version']:raise ValueError('Processing dependency fingerprint changed')
    return processing.review_annotations()


if __name__=='__main__':freeze(sys.argv[1] if len(sys.argv)>1 else None)
