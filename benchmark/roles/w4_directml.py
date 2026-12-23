"""Windows-only W4 assignment equivalence diagnostic. Never publish to the dashboard."""
from dataclasses import asdict
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from time import perf_counter

from experiment import ROOT, core_fingerprint, current, digest


def run(exp, device, output):
    if output.exists() or os.name != "nt" or device < 0:
        raise ValueError("Requires Windows, a DXGI adapter index and a new output file")
    sys.path.insert(0,str(exp.parent/"tools/directml"))
    os.environ["HF_HUB_OFFLINE"]="1"
    import onnxruntime as ort
    from fastembed import TextEmbedding
    from matching_isolated import assignments, inputs
    from auxiliary import activate_frozen
    from config import MatchConfig
    from events.similarity import _ENCODERS, _DENSE_CACHE
    from a2.projection import canonical_projection, stream_projection
    from baseline import validate_outputs
    if "DmlExecutionProvider" not in ort.get_available_providers():
        raise RuntimeError("Install onnxruntime-directml in the isolated tools/directml directory")
    activate_frozen(exp)
    frame, ref = inputs(exp)
    pointer = ROOT/"data_artifacts/dashboard_current.json"
    before, core = digest(pointer), core_fingerprint()
    control = exp/"p1_w4_isolated_n5_v1_report.json"
    prior = json.loads(control.read_bytes())
    receipt = json.loads((exp/"p1_w4_report_v1.json").read_bytes())["steps"]["w4_report"]
    if (receipt["status"]!="passed" or digest(control)!=receipt["evidence"]["sha256"]
            or prior["reference_sha256"]!=ref or prior["core_sha256"]!=core or prior["status"]!="passed"):
        raise ValueError("Changed W4 reference")
    policy = json.loads((exp/"auxiliary_manifest.json").read_bytes())["matching"]
    model = policy["semantic_model"]
    cache = str((ROOT/"data/models/fastembed").resolve())
    encoder = TextEmbedding(model_name=model,cache_dir=cache,threads=8,local_files_only=True,
                            providers=[("DmlExecutionProvider",{"device_id":str(device)}),"CPUExecutionProvider"])
    providers = encoder.model.model.get_providers()
    if providers[0]!="DmlExecutionProvider" or _ENCODERS or _DENSE_CACHE:
        raise RuntimeError("Expected a fresh DirectML session")
    _ENCODERS[model,cache]=encoder
    metrics = {}
    with TemporaryDirectory() as tmp:
        root=Path(tmp)
        paths={}
        for i, part in enumerate(frame.partition_by("source")):
            path=root/f"{i}.parquet"
            paths[part["source"][0]]=path
            part.write_parquet(path)
        for mode,radius in (("batch",48),("stream",24)):
            config=MatchConfig(radius_hours=radius)
            if asdict(config)!=dict(policy,radius_hours=radius):
                raise ValueError("Matching settings differ")
            target=root/(mode+".duckdb")
            origin=exp/"matching_checks"/prior["trials"][0]["id"]/(mode+"_assignments.json")
            if digest(origin)!=prior["assignments_sha256"][mode]:
                raise ValueError("Changed assignment reference")
            expected=json.loads(origin.read_bytes())
            started=perf_counter()
            if mode=="batch":
                canonical_projection(paths,target,config=config)
            else:
                stream_projection(paths,frame,target,config=config)
            actual=assignments(target,mode)
            if set(expected)!=set(actual) or set(actual)!=set(frame["article_key"]) or not _DENSE_CACHE:
                raise ValueError("Incomplete W4 projection")
            metrics[mode]=dict(changed=sum(actual[k]!=v for k,v in expected.items()),
                               elapsed_s=perf_counter()-started, cached_vectors=len(_DENSE_CACHE))
            print(mode,metrics[mode],flush=True)
        check=validate_outputs(frame,frame["article_key"].to_list(),root/"batch.duckdb",root/"stream.duckdb")
    if digest(pointer)!=before or core!=core_fingerprint():
        raise ValueError("Core or dashboard pointer changed")
    with output.open("x",encoding="utf8") as handle:
        json.dump(dict(reference=ref,core=core,articles=frame.height,ort=ort.__version__,
                       providers=providers,adapter=device,metrics=metrics,counts=check["counts"],
                       equivalent=prior["counts"]==check["counts"] and not any(r["changed"] for r in metrics.values()),
                       ranking_eligible=False,scope="Windows diagnostic, shared encoder cache across modes."),
                  handle,indent=2)


if __name__=="__main__":
    run(current(sys.argv[1]).resolve(),int(sys.argv[2]),Path(sys.argv[3]))
