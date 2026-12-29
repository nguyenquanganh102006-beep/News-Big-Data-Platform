"""Audited article membership for F2–F4 and G3, no raw documents in output."""

from collections import Counter

import polars as pl


def share(k, n):
    return k / n if n else None


def distribution(x):
    return dict(
        mean=x.mean(),
        median=x.median(),
        p95=x.quantile(0.95, interpolation="linear"),
        maximum=x.max(),
    )


def language(value):
    return (value or "").strip().casefold() or "unknown"


def run(events, articles, links, reviews, catalog, extracted):
    kept = catalog.filter(~pl.col("is_duplicate").fill_null(False))
    uncertain = kept.filter(pl.col("accident_label") == "uncertain").height
    pending = reviews.filter(pl.col("status") == "pending")["article_key"]
    assigned = set(links["article_key"])
    eligible = set(articles["article_key"])
    if (
        set(kept.filter(pl.col("accident_label") == "accident")["article_key"]) != eligible
        or len(eligible) != articles.height
        or len(assigned) != links.height
        or assigned.intersection(pending)
        or assigned.union(pending) != eligible
        or None in eligible
        or pending.n_unique() != len(pending)
    ):
        raise ValueError("Matching requires an exact partition into linked and pending articles")
    ex = extracted.join(articles.select("article_key"), on="article_key", how="semi")
    if set(ex["article_key"]) != eligible or ex.height != len(eligible):
        raise ValueError("Each eligible article needs exactly one extraction record")
    flagged = ex.filter(pl.col("review_reasons").list.len() > 0).height
    members = links.join(
        articles.select("article_key", "published_at", "language", "source"),
        on="article_key",
        validate="1:1",
    )
    counts = members.group_by("event_id").agg(
        pl.len().alias("actual"),
        pl.col("source").drop_nulls().n_unique().alias("sources"),
        pl.col("language").unique().alias("member_languages"),
        pl.col("published_at").min().alias("first"),
        pl.col("published_at").max().alias("last"),
        pl.col("published_at").count().alias("dated"),
        (pl.col("decision") == "new_event").sum().alias("anchors"),
        (pl.col("decision") == "matched").sum().alias("matched"),
    )
    ev = (
        events.select("event_id", "article_count", "first_published_at", "last_published_at")
        .join(counts, on="event_id", validate="1:1")
        .sort("event_id")
    )
    n, m = events.height, articles.height
    if (
        ev.height != n
        or counts.height != n
        or ev["actual"].ne_missing(ev["article_count"]).any()
        or ev.filter((pl.col("anchors") != 1) | (pl.col("matched") + 1 != pl.col("actual"))).height
    ):
        raise ValueError("Event links do not reconcile with canonical counts or decisions")

    lang_rows = []
    multilingual = 0
    for level, data in (
        ("silver", Counter(map(language, kept["language"]))),
        ("gold_article", Counter(map(language, articles["language"]))),
        (
            "event",
            Counter(
                "+".join(sorted(set(map(language, values)))) for values in ev["member_languages"]
            ),
        ),
    ):
        size = sum(data.values())
        if level == "event":
            multilingual = sum(
                k for label, k in data.items() if len(set(label.split("+")) - {"unknown"}) > 1
            )
        for label in sorted(set(data) | {"en", "vi", "unknown"}):
            lang_rows.append(
                dict(
                    level=level,
                    language=label,
                    count=data[label],
                    population=size,
                    share=share(data[label], size),
                )
            )
    known = sum(1 for v in ev["member_languages"] if all(language(s) != "unknown" for s in v))
    multi = ev.filter(pl.col("actual") > 1)
    frequencies = ev.group_by("actual", "sources").len(name="events").sort("actual", "sources")
    article_stats = distribution(ev["actual"])
    freq_rows = [
        dict(**row, **article_stats, single=n - multi.height, multiple=multi.height)
        for row in frequencies.iter_rows(named=True)
    ]

    # A missing publication timestamp for any member makes the span a lower bound.
    dated = ev.filter(
        (pl.col("dated") == pl.col("actual"))
        & (pl.col("first") == pl.col("first_published_at"))
        & (pl.col("last") == pl.col("last_published_at"))
        & (pl.col("last") >= pl.col("first"))
    ).with_columns(
        ((pl.col("last") - pl.col("first")).dt.total_microseconds() / 3_600_000_000).alias("hours")
    )
    spans = []
    for group, x in (("all", dated), ("multiple", dated.filter(pl.col("actual") > 1))):
        hours = x["hours"]
        stats = distribution(hours)
        beyond = (hours > 72).sum()
        stats.update(
            group=group,
            valid=x.height,
            share_4h=share((hours <= 4).sum(), x.height),
            share_72h=share((hours <= 72).sum(), x.height),
            over_72h=beyond,
        )
        for label, k in (
            ("0", (hours == 0).sum()),
            ("(0,4]", ((hours > 0) & (hours <= 4)).sum()),
            ("(4,24]", ((hours > 4) & (hours <= 24)).sum()),
            ("(24,72]", ((hours > 24) & (hours <= 72)).sum()),
            (">72", beyond),
        ):
            spans.append(dict(**stats, hours_bin=label, events=k))
    long = dated.filter(pl.col("hours") > 72)
    for key, h in long.select("event_id", "hours").iter_rows():
        spans.append(dict(group="detail", event_id=key, hours=h))
    for row in spans:
        for key in (*spans[0], "event_id", "hours"):
            row.setdefault(key, None)
    outcomes = []
    for stage, reason, k, total in (
        ("classification", "uncertain", uncertain, kept.height),
        ("extraction", "review_reasons", flagged, m),
        ("matching", "eligible", m, m),
        ("matching", "linked", links.height, m),
        ("matching", "new_event", ev["anchors"].sum(), m),
        ("matching", "matched", ev["matched"].sum(), m),
        ("matching", "pending", len(pending), m),
    ):
        outcomes.append(
            dict(stage=stage, group=reason, articles=k, population=total, share=share(k, total))
        )
    source = "Gold canonical_events, canonical_event_articles, canonical_articles"
    span = spans[5]
    return {
        "F2": dict(
            name="Ngôn ngữ bài và vụ",
            question="Các nguồn tin dùng ngôn ngữ nào?",
            source="Silver catalog + " + source,
            fields="article_key, is_duplicate, language, event_id",
            rules="Silver bỏ trùng. Mỗi vụ đóng góp đúng một tập ngôn ngữ đã sắp xếp, kể cả unknown.",
            insight=f"{multilingual}/{n} vụ có hơn một ngôn ngữ xác định. "
            f"Không thể cộng số bài của {m} đầu vào Gold để thay cho số vụ.",
            limits="Độ phủ đầu mục đếm vụ có ngôn ngữ đầy đủ. Nhãn có thể mặc định từ nguồn.",
            improve="Đối chiếu nội dung các nguồn song ngữ.",
            status="READY" if known == n else "PARTIAL",
            total=n,
            eligible=known,
            rows=lang_rows,
            operations="COUNT articles by language, JOIN links, GROUP BY sorted distinct language sets",
        ),
        "F3": dict(
            name="Số bài và nguồn trên vụ",
            question="Bao nhiêu vụ được nhiều bài đề cập?",
            source=source,
            fields="article_key, event_id, article_count, source, decision",
            rules="Kiểm tra khóa duy nhất, một new_event/vụ và article_count. Phân vị tuyến tính. "
            "Thống kê chung lặp trên các ô, actual là số bài từng vụ.",
            insight=f"{multi.height}/{n} vụ có nhiều bài, trong đó {multi.filter(pl.col('sources') > 1).height} "
            "vụ có nhiều nguồn. Nhiều bài không đảm bảo nguồn độc lập.",
            limits="Bản đăng lại còn sót có thể tăng số bài.",
            improve="Rà soát các vụ nhiều bài cùng nguồn.",
            status="READY",
            total=n,
            eligible=n,
            rows=freq_rows,
            operations="JOIN by article_key, COUNT DISTINCT articles and sources per event, histogram and quantiles",
        ),
        "F4": dict(
            name="Khoảng đưa tin",
            question="Các bài cùng vụ cách nhau bao lâu?",
            source=source,
            fields="event_id, article_key, published_at, first_published_at, last_published_at, article_count",
            rules="Đối chiếu min/max thành viên, yêu cầu đủ giờ đăng UTC. Đơn vị giờ. "
            "Các tỷ lệ trên số vụ hợp lệ từng nhóm. Phân vị tuyến tính. Độ phủ đầu mục tính trên vụ nhiều bài.",
            insight=f"Trong {span['valid']}/{multi.height} vụ nhiều bài đủ ngày đăng, "
            f"{span['over_72h']} vụ vượt 72 giờ. {n - multi.height} vụ một bài làm dồn khối lượng vào 0 giờ.",
            limits="Không đo recall của matching. Vụ một bài có khoảng bằng 0.",
            improve="Thu thập nhãn độc lập cho các cặp tin cách xa nhau.",
            status=(
                "BLOCKED" if not span["valid"] else "READY" if dated.height == n else "PARTIAL"
            ),
            total=multi.height,
            eligible=span["valid"],
            rows=spans,
            operations="Validate member times then compute last minus first, quantiles and bins by cohort",
        ),
        "G3": dict(
            name="Tỷ lệ ghép vụ",
            question="Bao nhiêu bài đã được gắn vào vụ?",
            source="Silver catalog, extracted + " + source + ", canonical_match_reviews",
            fields="is_duplicate, accident_label, review_reasons, article_key, event_id, decision, status",
            rules="Mẫu số theo từng bước. Linked = new_event + matched. Pending tách khỏi linked. "
            "Extraction đếm bài đủ điều kiện có cờ, không mặc nhiên là pending.",
            insight=f"{links.height}/{m} bài gắn vào vụ, {len(pending)} chờ ghép. "
            f"{uncertain} bài chưa rõ nhãn ở bước lọc không thuộc mẫu số matching.",
            limits="Đây là tỷ lệ gắn khóa, không đo độ đúng của quyết định.",
            improve="Đối chiếu quyết định ghép với mẫu đã gán nhãn.",
            status="READY",
            total=m,
            eligible=m,
            rows=outcomes,
            operations="Partition eligible keys by decision and pending status, COUNT and divide per stage",
        ),
    }
