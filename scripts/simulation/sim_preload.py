"""Share the offline gazetteer without forking the running Batch process."""

import gc
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
import sys


def preload():
    # Avoid initializing the Polars thread pool via extractors.__init__ before fork.
    path = Path(__file__).resolve().parents[2] / "src/news_platform/extraction/geography.py"
    spec = spec_from_file_location("news_platform.extraction.geography", path)
    module = module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    module.gazetteer()
    gc.collect()
    gc.freeze()


if __name__ == "scripts.simulation.sim_preload":
    preload()
