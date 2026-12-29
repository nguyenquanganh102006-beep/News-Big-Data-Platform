"""Mark near-duplicate articles with TF-IDF cosine similarity.

Original Silver rows are preserved. Downstream filtering consumes only the
canonical rows, while the deduplicated Silver output retains the audit markers.
"""

from collections import defaultdict, deque
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
import html
import json
import math
import re
from pathlib import Path
from tempfile import NamedTemporaryFile
import unicodedata

from bs4 import BeautifulSoup
import polars as pl
from sklearn.feature_extraction.text import TfidfVectorizer

from news_platform.config import (
    DEDUPLICATED_DATA_DIR,
    DUPLICATE_ALGORITHM_VERSION,
    DUPLICATE_SIMILARITY_THRESHOLD,
    DUPLICATE_WINDOW_HOURS,
    FILTER_SOURCES,
    RSS_SOURCES,
)
from .utils import dedup_add_article_identity
from .duplicate_evidence import (
    content_key,
    title_guard,
    description_tokens,
    description_adds_information,
    casualty_facts,
)


RESULT_COLUMNS = {
    "is_duplicate": pl.Boolean,
    "duplicate_of_article_key": pl.String,
    "duplicate_similarity": pl.Float64,
    "duplicate_algorithm": pl.String,
    "duplicate_status": pl.String,
    "duplicate_candidate_of_article_key": pl.String,
    "duplicate_candidate_similarity": pl.Float64,
}


def _plain(value):
    if not isinstance(value, str) or not value.strip():
        return ""
    text = BeautifulSoup(html.unescape(value), "html.parser").get_text(" ", strip=True)
    text = " ".join(unicodedata.normalize("NFC", text).casefold().split())
    # WordPress syndication footer: publisher/channel numbers are not article
    # facts and must not make verbatim copies look like numerical updates.
    return re.sub(r"\bthe post\b.*?\bappeared first on\b.*$", "", text).strip()


def _utc(value):
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str) and value.strip():
        text = value.strip()
        try:
            parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
        except ValueError:
            try:
                parsed = parsedate_to_datetime(text)
            except (TypeError, ValueError, OverflowError):
                return None
    else:
        return None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return None
    try:
        return parsed.astimezone(timezone.utc)
    except (ValueError, OverflowError):
        return None


def detect_duplicate_articles(
    frame: pl.DataFrame,
    *,
    threshold=DUPLICATE_SIMILARITY_THRESHOLD,
    window_hours=DUPLICATE_WINDOW_HOURS,
) -> pl.DataFrame:
    """Return every row with duplicate markers; choose earliest publication as canonical.

    Similarity uses title/description and available saved content. Only prior canonical
    articles published within the inclusive time window can suppress a row.
    Stable source/key ordering resolves identical publication timestamps.
    """
    if (
        not isinstance(threshold, (int, float))
        or isinstance(threshold, bool)
        or not 0 <= threshold <= 1
    ):
        raise ValueError("threshold must be between 0 and 1")
    if (
        not isinstance(window_hours, (int, float))
        or isinstance(window_hours, bool)
        or not math.isfinite(window_hours)
        or window_hours <= 0
    ):
        raise ValueError("window_hours must be finite and positive")
    required = {"article_key", "source", "title", "description", "pub_date"}
    missing = required - set(frame.columns)
    if missing:
        raise ValueError(f"Duplicate input missing columns: {', '.join(sorted(missing))}")

    clean = frame.drop([column for column in RESULT_COLUMNS if column in frame.columns])
    count = clean.height
    if count == 0:
        return clean.with_columns(
            [pl.Series(name, [], dtype=dtype) for name, dtype in RESULT_COLUMNS.items()]
        )

    titles = clean["title"].to_list()
    descriptions = clean["description"].to_list()
    bodies = clean["content"].to_list() if "content" in clean.columns else [None] * count
    languages = clean["language"].to_list() if "language" in clean.columns else [None] * count
    leads = [(_plain(t) + " " + _plain(d)).strip() for t, d in zip(titles, descriptions)]
    plain_descriptions = [_plain(d) for d in descriptions]
    description_sets = [description_tokens(d) for d in plain_descriptions]
    body_texts = [_plain(body) for body in bodies]
    copy_keys = [
        (content_key(description), content_key(body))
        for description, body in zip(plain_descriptions, body_texts)
    ]
    title_guards = [title_guard(str(t or "")) for t in titles]
    sufficient = [
        max(len(re.findall(r"\w+", description)), len(re.findall(r"\w+", body))) >= 6
        for description, body in zip(plain_descriptions, body_texts)
    ]
    facts_cache = {}

    def facts(index):
        if index not in facts_cache:
            facts_cache[index] = casualty_facts(
                leads[index] + " " + body_texts[index], languages[index]
            )
        return facts_cache[index]

    from news_platform.matching.profile import text_profile

    place_profiles = [
        text_profile(" ".join(str(v or "") for v in (t, d)), "")["places"]
        for t, d in zip(titles, descriptions)
    ]
    english_roads = []
    for title, description in zip(titles, descriptions):
        raw = " ".join(str(v or "") for v in (title, description))
        matches = re.findall(
            r"\b(?:(?:Interstate|Highway|US|SH|SR|NH|I)[ -]?\d+[A-Z]?|[A-Z][a-z]+(?:\s+[A-Z][a-z]+){0,2}\s+(?:Road|Street|Avenue|Boulevard|Lane|Drive))\b",
            raw,
        )
        english_roads.append({_plain(re.sub(r"^(?:The|On|At|Near)\s+", "", v)) for v in matches})
    structured = {
        field: clean[field].to_list()
        for field in ("country", "region", "city", "province", "road", "incident_date")
        if field in clean.columns
    }
    structured = {field: [_plain(v) for v in values] for field, values in structured.items()}

    def signature(text):
        if not text:
            return None
        words = dict(
            zip(
                (
                    "one",
                    "two",
                    "three",
                    "four",
                    "five",
                    "six",
                    "seven",
                    "eight",
                    "nine",
                    "ten",
                    "eleven",
                    "twelve",
                ),
                range(1, 13),
            )
        )
        text = re.sub(r"\b(?:" + "|".join(words) + r")\b", lambda m: str(words[m.group()]), text)
        patterns = (
            r"\b\d+(?:[./:-]\d+)*\b",
            r"\b(?:one|two|three|four|five|six|seven|eight|nine|ten|eleven|twelve|một|hai|ba|bốn|năm|sáu|bảy|tám|chín|mười)\b",
            r"\b(?:no|not|nobody|none|unconfirmed|không|chưa)\b",
        )
        return tuple(frozenset(re.findall(pattern, text)) for pattern in patterns)

    signatures = [(signature(lead), signature(body)) for lead, body in zip(leads, body_texts)]
    documents = leads

    # Content participates when both sides have it; RSS-only matching stays
    # possible without treating an unseen body as identical to a saved body.
    def compatible(left, right):
        if not sufficient[left] or not sufficient[right]:
            return False
        if languages[left] and languages[right] and languages[left] != languages[right]:
            return False
        a, b = title_guards[left], title_guards[right]
        if a[:2] != b[:2] or (a[2] and b[2] and a[2] != b[2]):
            return False
        if description_adds_information(description_sets[left], description_sets[right]):
            return False
        for values in structured.values():
            a, b = values[left], values[right]
            if a and b and a != b:
                return False
        for kind in ("road", "bridge", "ward"):
            a, b = set(place_profiles[left][kind]), set(place_profiles[right][kind])
            if len(a) == len(b) == 1 and not a & b:
                return False
        a, b = english_roads[left], english_roads[right]
        if len(a) == len(b) == 1 and not a & b:
            return False
        return True

    dates = [_utc(value) for value in clean["pub_date"].to_list()]
    keys = clean["article_key"].to_list()
    sources = clean["source"].to_list()

    vectors = None
    lead_vectors = None
    if any(documents):
        vectorizer = TfidfVectorizer(
            analyzer="char_wb",
            ngram_range=(3, 5),
            sublinear_tf=True,
        )
        try:
            vectors = vectorizer.fit_transform(
                [(doc + " " + body).strip() for doc, body in zip(documents, body_texts)]
            )
            lead_vectors = vectorizer.transform(leads)
        except ValueError as error:
            if "empty vocabulary" not in str(error):
                raise

    order = sorted(
        range(count),
        key=lambda i: (
            dates[i] is None,
            dates[i] or datetime.max.replace(tzinfo=timezone.utc),
            str(sources[i] or ""),
            str(keys[i] or ""),
            i,
        ),
    )
    is_duplicate = [False] * count
    duplicate_of = [None] * count
    similarities = [None] * count
    candidate_of = [None] * count
    candidate_similarity = [None] * count
    # Exact guard signatures partition candidates before sparse cosine work;
    # this preserves decisions and avoids repeatedly parsing every pair.
    active = defaultdict(deque)
    window = timedelta(hours=window_hours)

    for index in order:
        published = dates[index]
        if published is None or not documents[index] or keys[index] is None or vectors is None:
            continue
        bucket = active[signatures[index]]
        while bucket and published - dates[bucket[0]] > window:
            bucket.popleft()
        candidates = [candidate for candidate in bucket if compatible(index, candidate)]
        if candidates:
            # TfidfVectorizer already L2-normalizes rows. Sparse dot products
            # are cosine scores, without renormalizing the same rows per pair.
            scores = (vectors[candidates] @ vectors[index].T).toarray().ravel()
            lead_scores = (lead_vectors[candidates] @ lead_vectors[index].T).toarray().ravel()
            # Shared boilerplate in a long body must not overwhelm distinct
            # headlines/leads. Both views must support the duplicate decision.
            scores = [min(float(a), float(b)) for a, b in zip(scores, lead_scores)]
            eligible = [
                position
                for position, score in enumerate(scores)
                if score >= threshold and facts(index) == facts(candidates[position])
            ]
            if not eligible:
                bucket.append(index)
                continue
            confirmed = [p for p in eligible if copy_keys[index] == copy_keys[candidates[p]]]
            best_position = max(confirmed or eligible, key=lambda position: float(scores[position]))
            score = max(0.0, min(1.0, float(scores[best_position])))
            if score >= threshold:
                canonical_index = candidates[best_position]
                if not confirmed:
                    # Similar wording is a review candidate. Keep it flowing
                    # through filtering/extraction/matching; new prose may
                    # contain facts which a bag-of-ngrams cannot validate.
                    candidate_of[index] = keys[canonical_index]
                    candidate_similarity[index] = score
                    bucket.append(index)
                    continue
                is_duplicate[index] = True
                duplicate_of[index] = keys[canonical_index]
                similarities[index] = score
                continue
        bucket.append(index)

    return clean.with_columns(
        [
            pl.Series("is_duplicate", is_duplicate, dtype=pl.Boolean),
            pl.Series("duplicate_of_article_key", duplicate_of, dtype=pl.String),
            pl.Series("duplicate_similarity", similarities, dtype=pl.Float64),
            pl.lit(DUPLICATE_ALGORITHM_VERSION).alias("duplicate_algorithm"),
            pl.Series(
                "duplicate_status",
                [
                    "duplicate" if is_duplicate[i] else "candidate" if candidate_of[i] else "unique"
                    for i in range(count)
                ],
                dtype=pl.String,
            ),
            pl.Series("duplicate_candidate_of_article_key", candidate_of, dtype=pl.String),
            pl.Series("duplicate_candidate_similarity", candidate_similarity, dtype=pl.Float64),
        ]
    )


def _write_parquet_atomic(frame, path):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=path.parent, suffix=".parquet", delete=False) as temporary:
        staged = Path(temporary.name)
    try:
        frame.write_parquet(staged)
        staged.replace(path)
    finally:
        staged.unlink(missing_ok=True)


def _write_json_atomic(value, path):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(
        mode="w", encoding="utf-8", dir=path.parent, suffix=".json", delete=False
    ) as temporary:
        staged = Path(temporary.name)
        json.dump(value, temporary, ensure_ascii=False, indent=2)
    try:
        staged.replace(path)
    finally:
        staged.unlink(missing_ok=True)


def run_content_dedup():
    """Rebuild content-duplicate annotations from all accumulated source Silver."""
    frames = []
    for source in FILTER_SOURCES:
        path = Path(RSS_SOURCES[source]["silver_save_path"])
        if not path.is_file():
            raise FileNotFoundError(f"Missing Silver input for content dedup: {path}")
        frame = pl.read_parquet(path)
        if "source" not in frame.columns:
            frame = dedup_add_article_identity(frame, source)
        elif frame.filter(pl.col("source") != source).height:
            raise ValueError(f"Unexpected source rows in {path}")
        elif "article_key" not in frame.columns:
            frame = dedup_add_article_identity(frame, source)
        frames.append(frame)

    combined = pl.concat(frames, how="diagonal_relaxed")
    tagged = detect_duplicate_articles(combined)
    output_dir = Path(DEDUPLICATED_DATA_DIR)
    per_source = {}
    for source in FILTER_SOURCES:
        part = tagged.filter(pl.col("source") == source)
        _write_parquet_atomic(part, output_dir / f"{source}.parquet")
        per_source[source] = {
            "input": part.height,
            "duplicates": part.filter(pl.col("is_duplicate")).height,
            "retained": part.filter(~pl.col("is_duplicate")).height,
        }
    duplicates = tagged.filter(pl.col("is_duplicate"))
    _write_parquet_atomic(duplicates, output_dir / "duplicates.parquet")
    result = {
        "algorithm": DUPLICATE_ALGORITHM_VERSION,
        "threshold": DUPLICATE_SIMILARITY_THRESHOLD,
        "window_hours": DUPLICATE_WINDOW_HOURS,
        "input": tagged.height,
        "duplicates": duplicates.height,
        "retained": tagged.height - duplicates.height,
        "candidates_retained": tagged.filter(pl.col("duplicate_status") == "candidate").height,
        "sources": per_source,
    }
    _write_json_atomic(result, output_dir / "manifest.json")
    return result


if __name__ == "__main__":
    print(json.dumps(run_content_dedup(), ensure_ascii=False, indent=2))
