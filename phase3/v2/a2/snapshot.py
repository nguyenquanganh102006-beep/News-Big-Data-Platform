from a2.processing import review_annotations,version
from pathlib import Path
import json

if __name__=="__main__":
    import shutil
    shutil.copytree("/app/data/models","/work/a2exec/data/models",dirs_exist_ok=True)
    target = Path("/work/a2-settings.json")
    tmp = target.with_suffix(".tmp")
    tmp.write_text(json.dumps([version(),review_annotations()]))
    tmp.replace(target)
