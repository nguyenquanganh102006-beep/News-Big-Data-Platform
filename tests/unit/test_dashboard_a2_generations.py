"""Dashboard contract over two distinct private native Gold generations."""

from datetime import datetime, timezone, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

import polars as pl
from streamlit.testing.v1 import AppTest

from news_platform.common.projection import stream_projection
from news_platform.batch.run import run_batch
from news_platform.config import MatchConfig
from news_platform.extraction.accident import extract_accident
from tests.unit.test_event_database import row


class DashboardGenerations(TestCase):
    def test_private_stores_history_today_filters_and_map(self):
        today = datetime.now(timezone(timedelta(hours=7))).date()
        title = "Colorado man killed in crash at same intersection where wife died"
        text = "A man whose wife was killed in 2024 died Monday following a crash."
        extracted = extract_accident(title, content=text, language="en")
        self.assertEqual(extracted.fatalities, 1)
        march = row(
            "march",
            title=title,
            description=text,
            fatalities=extracted.fatalities,
            pub_date="2026-03-15T12:00:00Z",
            province=None,
            district="Denver",
            country="United States",
            region="Colorado",
            city="Denver",
            language="en",
        )
        local = row(
            "today",
            pub_date=f"{today}T00:15:00+07:00",
            country="Vietnam",
            region="Hà Nội",
            city="Hà Nội",
            language="vi",
        )
        with TemporaryDirectory() as tmp, patch("news_platform.config.DATA_DIR", tmp):
            root = Path(tmp)
            batch = root / "gold/batch/canonical.duckdb"
            live = root / "gold/streaming/provisional.duckdb"
            batch.parent.mkdir(parents=True)
            paths = {"test": root / "test.parquet"}
            config = MatchConfig(semantic_model=None)
            pl.DataFrame([march, local]).write_parquet(paths["test"])
            run_batch(paths, batch, config=config)
            frame = pl.DataFrame([local]).with_columns(pl.lit("accident").alias("accident_label"))
            frame.write_parquet(paths["test"])
            stream_projection(paths, frame, live, config=config)
            before = [path.read_bytes() for path in (batch, live)]
            app = AppTest.from_file(
                str(Path("src/news_platform/dashboard/app.py").resolve()), default_timeout=60
            )

            def check(total, deaths, new):
                app.run()
                self.assertFalse(app.exception)
                self.assertFalse(app.error)
                self.assertEqual(
                    [app.metric[i].value for i in (0, 1, 5)], [str(total), str(deaths), str(new)]
                )

            check(2, 3, 1)
            self.assertEqual([app.metric[i].value for i in (3, 4)], ["2", "2"])
            self.assertTrue(any(c.value.startswith("2/2 vụ") for c in app.caption))
            app.multiselect[2].set_value(["en"])
            check(1, 1, 0)
            app.multiselect[2].set_value(["vi"])
            app.multiselect[0].set_value(["Vietnam"])
            check(1, 2, 1)
            self.assertTrue(any("Hà Nội" in x for x in app.multiselect[1].options))
            app.radio(key="territory_level").set_value("Tỉnh / bang")
            check(1, 2, 1)
            self.assertTrue(any(c.value.startswith("1/1 vụ") for c in app.caption))
            app.multiselect[0].set_value([])
            app.multiselect[2].set_value([])
            next(w for w in app.selectbox if w.label == "Kho tai nạn").set_value(
                "streaming/provisional.duckdb"
            )
            check(1, 2, 1)
            next(w for w in app.selectbox if w.label == "Kho tai nạn").set_value(
                "batch/canonical.duckdb"
            )
            check(2, 3, 1)
            self.assertEqual(before, [path.read_bytes() for path in (batch, live)])
