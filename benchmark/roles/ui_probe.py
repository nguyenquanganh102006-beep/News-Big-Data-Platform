"""Exercise real dashboard controls on an isolated final generation."""
import json,sys
from pathlib import Path
from unittest.mock import patch
ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(Path(__file__).parent)]
from streamlit.testing.v1 import AppTest
from dashboard.data import read_dashboard_database
from a2.config import atomic_json


def run(trial):
    trial=Path(trial).resolve()
    probe=json.loads((trial/'geography_serving_probe.json').read_text(encoding='utf-8'))
    assert probe['passed']
    generation=(trial.parents[1]/probe['inspection_alias_relative_to_experiment']
                if probe.get('inspection_alias_relative_to_experiment') else Path(probe['inspection_alias']))
    expected=len(read_dashboard_database(generation/'gold/batch/canonical.duckdb')['events'])
    streaming=len(read_dashboard_database(generation/'gold/streaming/provisional.duckdb')['events'])
    with patch('dashboard.accidents.discover_datasets',return_value={'probe':generation}),patch('config.DATA_DIR',str(generation.parent/'unused_data')):
        app=AppTest.from_file(str(ROOT/'src/dashboard/app.py'),default_timeout=90).run()
        assert not app.exception,str(app.exception)
        assert app.metric[0].value==f'{expected:,}'
        next(w for w in app.multiselect if w.label=='Ngôn ngữ nguồn tin').set_value(['en']).run()
        assert not app.exception,str(app.exception)
        next(w for w in app.multiselect if w.label=='Ngôn ngữ nguồn tin').set_value([]).run()
        next(w for w in app.selectbox if w.label=='Kho tai nạn').set_value('streaming/provisional.duckdb').run()
        assert not app.exception,str(app.exception)
        assert not app.error,[item.value for item in app.error]
        assert app.metric and app.metric[0].value==f'{streaming:,}',"Wrong streaming event count"
        for section in ('Danh sách vụ tai nạn','Cần xác minh','Luồng dữ liệu','Thống kê tai nạn'):
            app.get('button_group')[0].set_value(section).run()
            assert not app.exception,str(app.exception)
    report=dict(passed=True,batch_events=expected,stream_events=streaming,english_filter=True,stream_switch=True,all_sections=True)
    atomic_json(trial/'dashboard_validation.json',report);print(json.dumps(report),flush=True)


if __name__=='__main__':run(sys.argv[1])
