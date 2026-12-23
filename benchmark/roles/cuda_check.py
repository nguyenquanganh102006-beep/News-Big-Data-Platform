"""Check the frozen encoder in the separate GPU worker before mixed replays."""
import json
import os
from pathlib import Path
import sys
from uuid import uuid4

from experiment import ROOT, core_fingerprint, current
from a2.config import atomic_json


def prime():
    from config import MatchConfig
    from events.similarity import _ENCODERS
    from fastembed import TextEmbedding
    import onnxruntime as ort
    import polars as pl
    cache = str((ROOT/"data/models/fastembed").resolve())
    model = MatchConfig().semantic_model
    if (os.environ.get("ROLE_CUDA")!="1" or ort.__version__!="1.23.2"
            or "CUDAExecutionProvider" not in ort.get_available_providers() or _ENCODERS):
        raise RuntimeError("Expected fresh isolated CUDA worker")
    encoder = TextEmbedding(model_name=model,cache_dir=cache,threads=8,local_files_only=True,
                            providers=["CUDAExecutionProvider","CPUExecutionProvider"])
    providers = encoder.model.model.get_providers()
    if providers[0]!="CUDAExecutionProvider":
        raise RuntimeError("CUDA unavailable at model load")
    _ENCODERS[model,cache]=encoder
    return dict(model=model,providers=providers,ort=ort.__version__,threads=pl.thread_pool_size(),
                cpu_max=Path("/sys/fs/cgroup/cpu.max").read_text().strip(),
                memory_max=int(Path("/sys/fs/cgroup/memory.max").read_text()))


def verify(exp):
    from auxiliary import activate_frozen
    from events.adapter import prepare_article
    from events.similarity import TextModel, _ENCODERS
    from matching_isolated import inputs
    import numpy as np
    activate_frozen(exp)
    frame, ref = inputs(exp)
    config = prime()
    texts = [prepare_article(row)["text"] for row in frame.iter_rows(named=True)]
    model = TextModel(texts)
    vectors = np.stack(list(model._dense.values()))
    if (len(_ENCODERS)!=1 or len(vectors)!=3170 or not np.isfinite(vectors).all()
            or config["threads"]!=16 or config["memory_max"]!=5*2**30):
        raise RuntimeError("Incomplete W4 CUDA diagnostic")
    data = dict(status="passed",core_sha256=core_fingerprint(),reference=ref,articles=len(texts),
                vectors=len(vectors),config=config,ranking_eligible=False)
    target=exp/"cuda_checks"/uuid4().hex
    target.mkdir(parents=True)
    atomic_json(target/"diagnostic.json",data)
    print(json.dumps(data),flush=True)


if __name__=="__main__":
    verify(current(sys.argv[1]).resolve())
