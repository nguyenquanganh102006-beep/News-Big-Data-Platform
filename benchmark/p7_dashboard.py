"""Run Streamlit against a private, verified W3 publication without changing its pointer."""
import argparse
import json
from pathlib import Path
import sys
import shutil
from tempfile import TemporaryDirectory
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT/"src"), str(ROOT/"benchmark/roles")]
import pandas as pd
from streamlit.testing.v1 import AppTest
from dashboard.data import read_database
from experiment import digest, current


def check(app, events):
    if app.exception or app.error:
        raise RuntimeError([x.value for x in [*app.exception, *app.error]])
    days = pd.to_datetime(events.first_published_at, utc=True, errors="coerce").dt.tz_convert("Asia/Ho_Chi_Minh")
    today = pd.Timestamp.now(tz="Asia/Ho_Chi_Minh").date()
    def totals(frame):
        counts = [len(frame)]
        for col in ("total_fatalities", "total_injuries"):
            counts.append(pd.to_numeric(frame[col], errors="coerce").sum(min_count=1))
        counts.append(frame.country.replace("",pd.NA).nunique())
        counts.append(len(frame.loc[frame.locality_label.ne("Chưa rõ"), ["country","locality_label"]].drop_duplicates()))
        return ["Chưa rõ" if pd.isna(n) else f"{int(n):,}" for n in counts]
    expected = totals(events) + totals(events.loc[days.dt.date.eq(today)])
    observed = [m.value for m in app.metric[:10]]
    if observed != expected:
        raise ValueError(f"Dashboard totals {observed} differ from Gold {expected}")
    return observed


def audit(trial):
    source = trial/"ui"
    pointer = source/"dashboard_current.json"
    manifest = json.loads(pointer.read_bytes())
    generation = (source/manifest["path"]).resolve()
    if (not generation.is_relative_to(source.resolve()) or manifest["run_id"] != trial.name
            or manifest["revision"] != manifest["batch_revision"]):
        raise ValueError("Expected an isolated, reconciled generation")
    paths = {"batch":"batch/canonical.duckdb", "stream":"streaming/provisional.duckdb"}
    files = [generation/"gold"/p for p in paths.values()] + [pointer, ROOT/"data_artifacts/dashboard_current.json"]
    before = [digest(f) for f in files]
    counts = json.loads((trial/"gold_reference_validation.json").read_bytes())
    summary = {}
    # DuckDB also resolves a .wal sibling. Deep OneDrive paths can exceed MAX_PATH.
    with TemporaryDirectory() as tmp, patch("config.DATA_DIR", tmp):
        local = Path(tmp)
        (local/"dashboard_current.json").write_text(json.dumps(dict(path="snapshot")))
        generation = local/"snapshot"
        for i, path in enumerate(paths.values()):
            target = generation/"gold"/path
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(files[i],target)
            if digest(target) != before[i]:
                raise ValueError("Private Gold copy failed checksum")
        shutil.copyfile(files[0].parents[2]/"manifest.json",generation/"manifest.json")
        app = AppTest.from_file(str(ROOT/"src/dashboard/app.py"), default_timeout=120).run()
        for mode, path in paths.items():
            events = read_database(generation/"gold"/path, lightweight=True)["events"]
            if (not counts[mode]["passed"] or len(events) != counts[mode]["counts"]["events"]["expected"]
                    or events.event_id.duplicated().any()):
                raise ValueError("Event reference mismatch")
            if mode == "stream":
                app.selectbox[0].set_value(path).run()
            if app.selectbox[0].value != path:
                raise ValueError("Unexpected store")
            results = dict(metrics=check(app, events))
            for lang in ("vi", "en"):
                app.multiselect[2].set_value([lang]).run()
                selected = events[events.languages.fillna("").str.split(" | ",regex=False).map(lambda xs:lang in xs)]
                if selected.empty:
                    raise ValueError("Missing language coverage")
                results[lang] = check(app, selected)
            app.multiselect[2].set_value([]).run()
            check(app, events)
            for level in ("Quốc gia", "Tỉnh / bang"):
                app.radio(key="territory_level").set_value(level).run()
                check(app, events)
                captions = [c.value for c in app.caption if "vụ tô được theo vùng" in c.value]
                if len(captions) != 1 or captions[0].startswith("0/"):
                    raise ValueError("Missing territory counts")
                results[level] = captions[0]
            app.radio(key="territory_level").set_value("Quốc gia").run()
            summary[mode] = results
        app.selectbox[0].set_value(paths["batch"]).run()
        if [m.value for m in app.metric[:10]] != summary["batch"]["metrics"] or app.error or app.exception:
            raise ValueError("Could not return to Batch")
    if before != [digest(f) for f in files]:
        raise ValueError("Database or pointer changed")
    return dict(status="passed", trial=trial.name, gold_sha256=before[:2], results=summary,
                scope="Streamlit AppTest of native W3 Gold, including map counts. No browser rendering.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("experiment")
    parser.add_argument("trial")
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    runs = current(args.experiment).resolve()/"runs"
    location = (runs/args.trial).resolve()
    if location.parent != runs:
        parser.error("Expected a private trial identifier")
    result = audit(location)
    with args.output.open("x",encoding="utf-8") as handle:
        json.dump(result,handle,ensure_ascii=False,indent=2)
