"""Read the single published historical dataset and its event database."""

from news_platform.common.local_files import input_path_for, table_paths
from news_platform.common.local_orc import read_frame
import json
from pathlib import Path

import duckdb
import pandas as pd
import streamlit as st


def discover_datasets(data_root, artifacts_root=None):
    root = Path(data_root).resolve()
    artifact_root = (
        Path(artifacts_root).resolve() if artifacts_root else root.parent / "data_artifacts"
    )
    pointer = artifact_root / "dashboard_current.json"
    pointer_root = artifact_root
    if not pointer.is_file():
        # Read legacy locations so existing local dashboards keep working before migration.
        pointer = root / "dashboard_current.json"
        pointer_root = root
    if pointer.is_file():
        target = (pointer_root / json.loads(pointer.read_text(encoding="utf-8"))["path"]).resolve()
        if not target.is_relative_to(pointer_root.resolve()) or not target.is_dir():
            raise ValueError("Invalid current dataset path")
        root = target
    return {"Toàn bộ lịch sử · bản hiện hành": root}


def load_articles(root):
    catalog = input_path_for(Path(root) / "articles.orc")
    if catalog.exists():
        try:
            return read_frame(catalog).to_pandas(), []
        except Exception as error:
            return pd.DataFrame(), [str(error)]
    frames, errors = [], []
    for path in sorted(table_paths(Path(root) / "silver" / "filtered", "*/classified")):
        try:
            frame = read_frame(path).to_pandas()
            frame["source"] = path.parent.name
            frames.append(frame)
        except Exception as error:
            errors.append(f"{path.parent.name}: {error}")
    return (pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()), errors


def load_pipeline_counts(root):
    """Read per-stage row counts from the manifest for the published snapshot."""
    manifest = Path(root) / "manifest.json"
    if not manifest.is_file():
        return None
    try:
        counts = json.loads(manifest.read_text(encoding="utf-8")).get("pipeline_counts")
    except (OSError, ValueError, TypeError):
        return None
    return counts if isinstance(counts, dict) else None


def discover_databases(root):
    gold = Path(root) / "gold"
    return {
        path.relative_to(gold).as_posix(): path
        for path in sorted(gold.rglob("*.duckdb"))
        if not any("stage" in part for part in path.relative_to(gold).parts)
    }


def read_database(path, *, lightweight=False):
    path = Path(path)
    if not path.is_file():
        raise FileNotFoundError(path)
    # Fixed identifiers only; never accept SQL or writable paths from query parameters.
    with duckdb.connect(str(path), read_only=True) as c:
        c.execute("SET enable_progress_bar=false")
        c.execute("SET threads=2")
        tables = {r[0] for r in c.execute("SHOW TABLES").fetchall()}
        for prefix, event_table, kind in (
            ("canonical_", "canonical_events", "Canonical · Batch"),
            ("provisional_", "provisional_events", "Provisional · Streaming"),
            ("", "accident_events", "Giai đoạn 3"),
        ):
            if event_table not in tables:
                continue
            if path.name == "merged.duckdb":
                kind = "Hợp nhất · Batch và Streaming"
            event_view = (
                prefix + "dashboard_events"
                if prefix + "dashboard_events" in tables
                else event_table
            )
            article_view = (
                prefix + "dashboard_articles"
                if prefix + "dashboard_articles" in tables
                else prefix + "articles"
            )
            events = c.execute(
                f"SELECT * FROM {event_view} ORDER BY anchor_published_at DESC"
            ).fetchdf()
            selection = "* EXCLUDE (extraction_payload)" if lightweight else "*"
            article_columns = {r[0] for r in c.execute(f"DESCRIBE {article_view}").fetchall()}
            if "extraction_payload" in article_columns:
                for field in (
                    "country",
                    "region",
                    "city",
                    "road",
                    "incident_date",
                    "language",
                    "country_method",
                    "publisher_country",
                ):
                    if field not in article_columns:
                        selection += (
                            f",json_extract_string(extraction_payload,'$.{field}') AS {field}"
                        )
            articles = c.execute(
                f"SELECT {selection} FROM {article_view} ORDER BY published_at DESC"
            ).fetchdf()
            links = c.execute(f"SELECT * FROM {prefix}event_articles").fetchdf()
            reviews = c.execute(
                f"SELECT * FROM {prefix}match_reviews WHERE status='pending'"
            ).fetchdf()
            titles = dict(zip(articles.get("article_key", []), articles.get("title", [])))
            urls = dict(zip(articles.get("article_key", []), articles.get("url", [])))
            sources = dict(zip(articles.get("article_key", []), articles.get("source", [])))
            for column, lookup in (
                ("title", titles),
                ("url", urls),
                ("source", sources),
                (
                    "language",
                    dict(
                        zip(
                            articles.get("article_key", []),
                            articles.get("language", [""] * len(articles)),
                        )
                    ),
                ),
            ):
                reviews[column] = reviews["article_key"].map(lookup)
            # Review entries without article keys still retain their original payload.
            for index, review in reviews.iterrows():
                try:
                    payload = json.loads(review["input_payload"])
                    for column, fallback in (
                        ("title", "title"),
                        ("url", "link"),
                        ("source", "source"),
                    ):
                        if pd.isna(reviews.at[index, column]):
                            reviews.at[index, column] = payload.get(fallback)
                except (TypeError, ValueError):
                    pass
            for field in ("country", "region", "city", "road", "incident_date", "languages"):
                if field not in events:
                    events[field] = None
            if event_view == event_table:
                # Native A2 generations need the same selected facts as the
                # enriched bilingual views. Read stored evidence, never infer
                # an event country/city from its publisher or capital here.
                from news_platform.dashboard.bilingual import selected_value

                def evidence(value):
                    try:
                        parsed = json.loads(value) if isinstance(value, str) else value
                        return parsed if isinstance(parsed, dict) else {}
                    except (ValueError, TypeError):
                        return {}

                facts = events["aggregation_evidence"].map(evidence)
                for field in ("country", "region", "city", "road", "incident_date"):
                    events[field] = facts.map(lambda value: selected_value(value, field))
                article_languages = dict(zip(articles["article_key"], articles["language"]))
                event_languages = {}
                for key, event in links[["article_key", "event_id"]].itertuples(
                    index=False, name=None
                ):
                    language = article_languages.get(key)
                    if language in ("vi", "en"):
                        event_languages.setdefault(event, set()).add(language)
                events["languages"] = events["event_id"].map(
                    lambda key: " | ".join(sorted(event_languages.get(key, set())))
                )
            events["locality_label"] = events.apply(locality_label, axis=1)
            events["area_label"] = events["locality_label"]
            if lightweight:
                reviews = reviews.drop(
                    columns=["input_payload", "decision_details"], errors="ignore"
                )
            reviews["review_category"] = reviews["reasons"].map(review_category)
            return {
                "kind": kind,
                "events": events,
                "articles": articles,
                "links": links,
                "reviews": reviews,
            }
    raise ValueError("Database chưa có schema sự kiện được hỗ trợ.")


@st.cache_data(max_entries=2, show_spinner=False)
def _dashboard_database(path, modified, size, reader_version):
    return read_database(path, lightweight=True)


def read_dashboard_database(path):
    path = Path(path)
    stamp = path.stat()
    return _dashboard_database(
        str(path.resolve()), stamp.st_mtime_ns, stamp.st_size, "native-geography-v3"
    )


def locality_label(row):
    """One first-level administrative area, separate from the country."""
    for field in ("province", "region"):
        value = row.get(field)
        if pd.notna(value) and str(value).strip() not in ("", "Chưa rõ"):
            return str(value).strip()
    return "Chưa rõ"


def area_label(row):
    return locality_label(row)


def review_category(value):
    if isinstance(value, str):
        try:
            codes = json.loads(value)
        except ValueError:
            codes = [value]
    else:
        codes = list(value) if value is not None else []
    if "upstream_scope_excluded" in codes:
        return "outside_scope"
    if "upstream_scope_uncertain" in codes:
        return "uncertain_scope"
    return "matching"


def filter_articles(frame, sources=(), labels=(), query="", dates=None):
    result = frame.copy()
    if result.empty:
        return result
    if sources:
        result = result[result["source"].isin(sources)]
    if labels and "accident_label" in result:
        result = result[result["accident_label"].isin(labels)]
    if query.strip():
        text = result.get("title", pd.Series("", index=result.index)).fillna("").astype(str)
        if "description" in result:
            text = text + " " + result["description"].fillna("").astype(str)
        result = result[text.str.contains(query.strip(), case=False, regex=False)]
    if dates and len(dates) == 2 and "pub_date" in result:
        times = (
            pd.to_datetime(result["pub_date"], utc=True, errors="coerce")
            .dt.tz_convert("Asia/Ho_Chi_Minh")
            .dt.date
        )
        result = result[(times >= dates[0]) & (times <= dates[1])]
    return result
