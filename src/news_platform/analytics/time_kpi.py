"""Reference KPIs for the frozen canonical cohort. Dates of reports are UTC."""

from collections import Counter
from datetime import date, datetime, timedelta

import polars as pl

PUBLISHED = datetime.fromisoformat("2026-12-01T10:17:29.756800+00:00")
AS_OF = PUBLISHED.date()
CALENDAR = (
    "https://xaydungchinhsach.chinhphu.vn/de-xuat-phuong-an-nghi-tet-am-"
    "lich-nghi-le-quoc-khanh-nam-2026-119251002130522291.htm"
)
HOLIDAYS = (("Tết", date(2026, 2, 14), 9), ("Quốc khánh", date(2026, 8, 29), 5))
METRICS = ("total_fatalities", "total_injuries")
BASE = "event_id, total_fatalities, total_injuries"
DATES = "first_published_at, incident_date"
BUCKETS = {"day": "1d", "week": "1w", "month": "1mo", "quarter": "1q", "year": "1y"}


def ratio(x, y):
    return x / y if x is not None and y else None


def aggregate():
    yield pl.len().alias("events")
    yield pl.any_horizontal([pl.col(c).is_not_null() for c in METRICS]).sum().alias("known_any")
    for name in METRICS:
        x = pl.col(name)
        yield pl.when(x.count() > 0).then(x.sum()).otherwise(None).alias(name)
        yield x.count().alias(name + "_known")


def with_rates(row):
    for c in METRICS:
        row[c + "_coverage"] = ratio(row[c + "_known"], row["events"])
    row["coverage_any"] = ratio(row["known_any"], row["events"])
    return row


def totals(frame):
    return with_rates(frame.select(*aggregate()).row(0, named=True))


def compare(events, today=AS_OF):
    result = []
    week = today - timedelta(days=today.weekday())
    month = today.replace(day=1)
    ranges = (
        ("day", today, today - timedelta(days=1)),
        ("week", week, week - timedelta(days=7)),
        ("month", month, (month - timedelta(days=1)).replace(day=1)),
    )
    for grain, start, previous in ranges:
        d = pl.col("reported")
        current = totals(events.filter(d.is_between(start, today)))
        prior = totals(events.filter((d >= previous) & (d < start)))
        for key in ("events", *METRICS):
            a, b = current[key], prior[key]
            gap = a - b if a is not None and b is not None else None
            result.append(
                dict(
                    grain=grain,
                    metric=key,
                    previous_start=previous.isoformat(),
                    current_start=start.isoformat(),
                    as_of=today.isoformat(),
                    incomplete=True,
                    current=a,
                    previous=b,
                    delta=gap,
                    delta_pct=100 * gap / b if gap is not None and b else None,
                )
            )
    return result


def series(frame):
    counts, values = [], []
    for axis in ("reported", "occurred"):
        subset = frame.drop_nulls(axis)
        for grain, step in BUCKETS.items():
            grouped = (
                subset.group_by(pl.col(axis).dt.truncate(step).alias("bucket"))
                .agg(*aggregate())
                .sort("bucket")
            )
            for row in grouped.iter_rows(named=True):
                key = dict(axis=axis, grain=grain, start=row.pop("bucket").isoformat())
                counts.append(dict(**key, events=row["events"]))
                values.append(dict(**key, **with_rates(row)))
    return counts, values


def weekdays(occurred):
    hits = Counter(d.weekday() for d in occurred)
    calendar = Counter()
    if occurred:
        first, last = min(occurred), max(occurred)
        calendar.update((first.weekday() + i) % 7 for i in range((last - first).days + 1))
    rows = []
    for label, keys in [(f"T{i + 2}" if i < 6 else "CN", [i]) for i in range(7)] + [
        ("T2–T6", range(5)),
        ("T7–CN", range(5, 7)),
    ]:
        n, days = sum(hits[k] for k in keys), sum(calendar[k] for k in keys)
        rows.append(
            dict(
                day=label,
                events=n,
                calendar_days=days,
                active_days=sum(d.weekday() in keys for d in set(occurred)),
                events_per_day=ratio(n, days),
            )
        )
    return rows


def holidays(frame):
    rows = []
    for name, start, days in HOLIDAYS:
        for part, offset in (("trước", -1), ("trong", 0), ("sau", 1)):
            first = start + timedelta(days=offset * days)
            last = first + timedelta(days=days - 1)
            subset = frame.filter(pl.col("occurred").is_between(first, last))
            values = totals(subset)
            rows.append(
                dict(
                    holiday=name,
                    period=part,
                    start=first.isoformat(),
                    end=last.isoformat(),
                    days=days,
                    active_days=subset["occurred"].n_unique(),
                    **values,
                    **{k + "_per_day": ratio(values[k], days) for k in ("events", *METRICS)},
                )
            )
    return rows


def classify(f, i):
    if f is not None and f > 0:
        return "Có tử vong"
    if i is not None and i > 0:
        return "Bị thương, tử vong chưa rõ" if f is None else "Bị thương, không tử vong"
    if f == i == 0:
        return "Xác nhận cả hai bằng 0"
    return "Chưa đủ thông tin"


def run(events, articles, links):
    n = events.height
    if events["event_id"].null_count() or events["event_id"].n_unique() != n:
        raise ValueError("Canonical event_id must be unique and non-null")
    df = events.with_columns(
        pl.col("first_published_at").dt.convert_time_zone("UTC").dt.date().alias("reported"),
        pl.col("incident_date")
        .cast(pl.String)
        .str.to_date("%Y-%m-%d", strict=False)
        .alias("occurred"),
        *[pl.when(pl.col(c) >= 0).then(pl.col(c)).otherwise(None).alias(c) for c in METRICS],
    )
    out = {}

    def add(
        key,
        name,
        question,
        fields,
        operations,
        rules,
        eligible,
        rows,
        insight,
        limits,
        improve,
        status=None,
        total=n,
        source="Gold canonical_dashboard_events",
    ):
        out[key] = dict(
            name=name,
            question=question,
            source=source,
            fields=fields,
            rules=rules,
            insight=insight,
            limits=limits,
            improve=improve,
            status=status
            or (
                "READY" if eligible and eligible == total else "PARTIAL" if eligible else "BLOCKED"
            ),
            total=total,
            eligible=eligible,
            rows=rows,
            operations=operations,
        )

    add(
        "A1",
        "Số vụ",
        "Có bao nhiêu vụ riêng biệt?",
        "event_id",
        "COUNT DISTINCT event_id",
        "Khóa không null và duy nhất trên canonical.",
        n,
        [{"events": n}],
        f"{n} vụ riêng biệt là mẫu số tính độ phủ, mỗi vụ có trọng số bằng nhau dù nhiều bài.",
        "Chỉ gồm vụ đã ghép trong kho này.",
        "Kiểm tra khóa sau mỗi lần ghép lại.",
    )
    distribution, notes = [], []
    stats = totals(df)
    for key, c, label in zip(("A2", "A3"), METRICS, ("tử vong", "bị thương")):
        x = df[c].drop_nulls()
        known = len(x)
        value = stats[c]
        q1, q3 = (x.quantile(q, interpolation="linear") for q in (0.25, 0.75))
        fence = q3 + 1.5 * (q3 - q1) if known else None
        high = (x > fence).sum() if known else 0
        summary = dict(
            metric=c,
            known=known,
            coverage=ratio(known, n),
            total=value,
            zero=(x == 0).sum(),
            missing=events[c].null_count(),
            invalid=n - known - events[c].null_count(),
            maximum=x.max(),
            upper_fence=fence,
            above_fence=high,
        )
        add(
            key,
            f"Tổng số người {label}",
            f"Ghi nhận bao nhiêu người {label}?",
            f"event_id, {c}",
            f"SUM({c}), COUNT({c}), COUNT IF zero, Q3 + 1.5 IQR",
            "Chỉ cộng số nguyên không âm. Không có số hợp lệ thì tổng null. Giữ ngoại lệ để rà soát.",
            known,
            [summary],
            f"{value} người trên {known}/{n} vụ biết số {label}, gồm {summary['zero']} vụ ghi 0. "
            f"Có {high} vụ trên ngưỡng IQR cần đối chiếu bằng chứng.",
            "Tổng đã biết có thể thiếu do tin chưa cập nhật.",
            "Đối chiếu cực trị với bản tin gốc.",
        )
        avg, p95 = x.mean(), x.quantile(0.95, interpolation="linear")
        notes.append(
            f"{label} trung bình {avg:.2f}, P95 {p95:.2f} trên {known} vụ"
            if known
            else f"chưa có số {label}"
        )
        distribution.extend(
            dict(**summary, mean=avg, median=x.median(), p95=p95, amount=v, events=k)
            for v, k in sorted(Counter(x).items())
        )
    add(
        "E4",
        "Thương vong mỗi vụ",
        "Mức trung bình và phần đuôi phân bố ra sao?",
        BASE,
        "GROUP BY metric, amount + AVG, MEDIAN, P95, IQR per metric",
        "Loại null riêng mỗi chỉ số. Phân vị nội suy tuyến tính. Thống kê chung lặp trên các bin, không cộng.",
        stats["known_any"],
        distribution,
        ", ".join(notes) + ". Phân vị giúp xem phần đuôi trong mẫu đã biết.",
        "Mẫu số hai chỉ số khác nhau.",
        "Tăng độ phủ tin cập nhật.",
        "PARTIAL" if any(stats[c + "_known"] < n for c in METRICS) and stats["known_any"] else None,
    )

    types = Counter(classify(f, i) for f, i in df.select(*METRICS).iter_rows())
    labels = list(
        dict.fromkeys(
            classify(f, i) for f, i in ((1, None), (0, 1), (None, 1), (0, 0), (None, None))
        )
    )
    a4 = {"Có thương vong": sum(types[k] for k in labels[:3]), **{k: types[k] for k in labels[3:]}}
    for key, groups, unknown, note in (
        ("A4", a4, types[labels[4]], f"{a4['Có thương vong']} vụ có ít nhất một chỉ số dương"),
        (
            "E2",
            {k: types[k] for k in labels},
            types[labels[4]] + types[labels[2]],
            f"{types[labels[2]]} vụ có người bị thương nhưng chưa biết số tử vong cần tách riêng",
        ),
    ):
        add(
            key,
            "Phân bố thương vong" if key == "A4" else "Nhóm mức độ nghiêm trọng",
            "Có bao nhiêu vụ thuộc từng nhóm?",
            BASE,
            "CASE mutually exclusive groups, COUNT, share",
            "Dương ở một trường là có thương vong. Chỉ cặp (0,0) xác nhận không có. E2 ưu tiên tử vong.",
            n - unknown,
            [dict(group=k, events=v, share=ratio(v, n)) for k, v in groups.items()],
            f"{note}. {unknown}/{n} vụ chưa đủ dữ liệu phân loại dứt khoát.",
            "Mẫu số tỷ trọng gồm tất cả vụ. Đây là quy ước phân tích, không phải phân loại pháp lý.",
            "Ghi rõ bằng chứng phủ định cho từng trường hợp 0.",
        )

    valid = df.filter(pl.col("first_published_at") <= PUBLISHED)
    comparisons = compare(valid)
    add(
        "A5",
        "So sánh kỳ",
        "Lượng ghi nhận và thương vong thay đổi ra sao?",
        BASE + ", first_published_at",
        "GROUP BY calendar period, current − previous, 100 × delta / previous",
        "Ngày UTC theo tin đầu. Tuần từ thứ Hai. Kỳ hiện tại dở dang, kỳ trước đầy đủ. Mẫu 0 hoặc thiếu cho % null.",
        valid.height,
        comparisons,
        f"Ngày chốt {AS_OF} có {comparisons[0]['current']} vụ, hôm trước {comparisons[0]['previous']}. "
        "Ngày chốt chưa hết nên chưa thể kết luận xu hướng.",
        f"Hôm nay cố định theo snapshot {PUBLISHED.isoformat()}. Không ngoại suy ngoài dữ liệu.",
        "So khớp cùng giờ chốt khi có watermark.",
        "PARTIAL" if valid.height else "BLOCKED",
    )
    occurred = df["occurred"].drop_nulls().to_list()
    counts, values = series(df)
    comment = (
        f"{len(occurred)}/{n} vụ có ngày xảy ra, {n - df['reported'].null_count()} có ngày đăng đầu. "
        "Hai chuỗi có mẫu số riêng."
    )
    for key, title, rows, fields in (
        ("B1", "Số vụ theo kỳ", counts, "event_id"),
        ("B2", "Thương vong theo kỳ", values, BASE),
    ):
        day = [r for r in rows if r["axis"] == "reported" and r["grain"] == "day"]
        peak = max(day, key=lambda r: r["events"], default=None)
        note = (
            f"Đỉnh ghi nhận {peak['start']} có {peak['events']} vụ."
            if peak and key == "B1"
            else f"{sum(r.get('known_any') == 0 for r in day)}/{len(day)} ngày có tin thiếu cả hai số cho mọi vụ."
        )
        add(
            key,
            title,
            "Mỗi ngày, tuần, tháng, quý và năm ghi nhận bao nhiêu?",
            fields + ", " + DATES,
            "GROUP BY axis, calendar bucket + "
            + ("COUNT" if key == "B1" else "SUM, COUNT KNOWN, coverage"),
            "reported theo đăng đầu UTC, occurred theo ngày trích xuất. Tuần từ thứ Hai. Chỉ kỳ có vụ, tổng rỗng null.",
            len(occurred)
            if key == "B1"
            else df.filter(
                pl.col("occurred").is_not_null()
                & pl.any_horizontal([pl.col(c).is_not_null() for c in METRICS])
            ).height,
            rows,
            comment + " " + note,
            "Độ phủ đầu mục tính trên trục xảy ra. Năm có thể được suy từ ngày đăng.",
            "Tách cờ năm suy luận và đánh dấu ngày không quan sát.",
        )
    week = weekdays(occurred)
    add(
        "B4",
        "Ngày trong tuần",
        "Ngày thường và cuối tuần khác nhau ra sao?",
        "event_id, incident_date",
        "GROUP BY ISO weekday, weekday/weekend. Divide by calendar days",
        "Theo ngày xảy ra. Đếm ngày lịch từ min đến max và ngày có vụ riêng. Hai dòng cuối tổng hợp lại bảy dòng đầu.",
        len(occurred),
        week,
        f"{week[-1]['events']} vụ cuối tuần trên {week[-1]['calendar_days']} ngày lịch, "
        f"{week[-2]['events']} vụ trong tuần trên {week[-2]['calendar_days']} ngày. Cần chuẩn hóa theo ngày.",
        "Khoảng trống có thể do thiếu tin.",
        "Bổ sung nhật ký độ phủ nguồn từng ngày.",
    )
    vn = df.filter(
        (pl.col("country") == "Vietnam") & (pl.col("country_method") != "publisher_default")
    )
    periods = holidays(vn)
    inside = sum(r["events"] for r in periods if r["period"] == "trong")
    selected = sum(r["events"] for r in periods)
    add(
        "B6",
        "Lễ và Tết tại Việt Nam",
        "Ghi nhận mỗi ngày trong kỳ nghỉ so với trước và sau thế nào?",
        BASE + ", incident_date, country, country_method",
        "JOIN VN holiday windows, GROUP BY holiday, relative period",
        f"[Lịch nghỉ công chức 2026]({CALENDAR}) gồm cuối tuần. So hai khoảng liền kề dài bằng kỳ nghỉ, "
        "loại publisher_default và phương pháp không rõ. Mẫu số là số ngày lịch, độ phủ đầu mục là tỷ lệ vụ VN trong sáu khoảng.",
        selected,
        periods,
        f"{inside} vụ trong 14 ngày nghỉ và {selected - inside} vụ trong 28 ngày đối chiếu. "
        "Mẫu nhỏ chỉ mô tả lượng ghi nhận.",
        "Chỉ Việt Nam. Ngày thiếu tin không chứng minh vắng tai nạn. Không suy luận nhân quả.",
        "Xác minh lịch riêng từng quốc gia và độ phủ nguồn theo ngày.",
        "PARTIAL" if selected else "BLOCKED",
        total=vn.height,
    )
    return out
