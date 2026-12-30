"""Event-first dashboard; articles are evidence, never accident counts."""

import pandas as pd
import altair as alt
import streamlit as st
from pymongo.errors import PyMongoError

from news_platform.dashboard.article_links import representative_urls
from news_platform.dashboard.data import locality_label
from news_platform.dashboard.statistics import local_times, event_periods, recent_year_events


def filter_events(events, provinces=(), query="", dates=None, *, countries=(), languages=()):
    result = events.copy()
    if provinces and ("province" in result or "locality_label" in result):
        field = "locality_label" if "locality_label" in result else "province"
        result = result[result[field].isin(provinces)]
    if countries:
        result = result[result["country"].fillna("Chưa rõ").isin(countries)]
    if languages:
        result = result[
            result["languages"]
            .fillna("")
            .map(lambda v: bool(set(str(v).split(" | ")) & set(languages)))
        ]
    if query.strip():
        text = pd.Series("", index=result.index, dtype=str)
        for field in ("event_id", "province", "country", "region", "vehicles_involved"):
            if field in result:
                text = text + " " + result[field].fillna("").astype(str)
        result = result[text.str.contains(query.strip(), case=False, regex=False)]
    if dates and len(dates) == 2:
        day = local_times(result, "first_published_at").dt.date
        result = result[day.ge(dates[0]) & day.le(dates[1])]
    return result


def event_metrics(events):
    result = {"events": len(events)}
    for column in ("total_fatalities", "total_injuries"):
        values = pd.to_numeric(
            events.get(column, pd.Series(index=events.index, dtype=float)), errors="coerce"
        )
        result[column] = values.sum(min_count=1)
        result[f"{column}_known"] = int(values.notna().sum())
    result["provinces"] = (
        events["area_label"].replace("Chưa rõ", pd.NA).nunique()
        if "area_label" in events
        else events["province"].nunique()
        if "province" in events
        else 0
    )
    if "locality_label" in events:
        result["provinces"] = (
            events.loc[events.locality_label.ne("Chưa rõ"), ["country", "locality_label"]]
            .drop_duplicates()
            .shape[0]
        )
    result["countries"] = (
        events["country"].replace("", pd.NA).dropna().nunique() if "country" in events else 0
    )
    return result


def metrics(heading, events):
    st.subheader(heading)
    values = event_metrics(events)
    columns = st.columns(5)
    for col, label, key in zip(
        columns,
        [
            "Vụ tai nạn đã ghi nhận",
            "Tử vong đã ghi nhận",
            "Bị thương đã ghi nhận",
            "Quốc gia",
            "Tỉnh / bang",
        ],
        ["events", "total_fatalities", "total_injuries", "countries", "provinces"],
    ):
        value = values[key]
        col.metric(label, "Chưa rõ" if pd.isna(value) else f"{int(value):,}")
    st.caption(
        f"Có số tử vong ở {values['total_fatalities_known']}/{len(events)} vụ; "
        f"có số bị thương ở {values['total_injuries_known']}/{len(events)} vụ. "
        "Tổng chỉ cộng các giá trị đã biết, mỗi vụ một lần; chưa biết không được coi là 0."
    )


def render(table):
    from news_platform.dashboard import merged

    today = pd.Timestamp.now(tz="Asia/Ho_Chi_Minh").date()

    @st.fragment(run_every=10)
    def watch_snapshot(shown):
        try:
            current = merged.revisions()
            follow_gold = (
                not shown[1] or st.session_state.get("dashboard_section") == "Luồng dữ liệu"
            )
            if (
                current[1] != shown[1]
                or (follow_gold and current[0] != shown[0])
                or pd.Timestamp.now(tz="Asia/Ho_Chi_Minh").date() != today
            ):
                st.rerun()
        except (PyMongoError, RuntimeError):
            st.warning("Không thể kiểm tra bản cập nhật MongoDB. Đang hiển thị dữ liệu đã tải.")

    st.title("Theo dõi tai nạn giao thông")
    st.markdown("Số vụ, thương vong và địa phương — từ các sự kiện đã được hệ thống tổng hợp.")
    try:
        heads = merged.revisions()
        with st.sidebar:
            st.markdown("### Theo dõi tai nạn")
            st.caption("Toàn bộ lịch sử trong bản dữ liệu hiện hành")
            selected = "Merged" if heads[1] else "Canonical"
            st.caption(f"Kho toàn bộ thời gian · {selected}")
            if st.button("Đọc lại dashboard", width="stretch"):
                merged.snapshot.clear()
                merged.provisional_today.clear()
                st.rerun()
        current_section = st.session_state.get("dashboard_section", "Thống kê tai nạn")
        detail = {
            "Danh sách vụ tai nạn": "list",
            "Cần xác minh": "reviews",
            "Luồng dữ liệu": "all",
        }.get(current_section, "events")
        cache_revision = (0, heads[1]) if selected == "Merged" and detail != "all" else heads
        snapshot = merged.snapshot(cache_revision, selected, detail)
    except (PyMongoError, RuntimeError):
        st.error("Chưa đọc được dữ liệu MongoDB. Kiểm tra kết nối và trạng thái kho Gold.")
        return
    watch_snapshot(snapshot["revision"])
    events = snapshot["events"].drop_duplicates("event_id")
    with st.sidebar:
        countries = st.multiselect("Quốc gia", sorted(events["country"].fillna("Chưa rõ").unique()))
        country_events = filter_events(events, countries=countries)
        provinces = st.multiselect(
            "Tỉnh / bang", sorted(country_events["locality_label"].dropna().unique())
        )
        languages = st.multiselect(
            "Ngôn ngữ nguồn tin",
            ["vi", "en"],
            format_func=lambda v: {"vi": "Tiếng Việt", "en": "Tiếng Anh"}[v],
        )
        query = st.text_input("Tìm vụ tai nạn", placeholder="Quốc gia, tỉnh/bang hoặc phương tiện…")
        dates = None
        if st.checkbox("Lọc ngày ghi nhận đầu tiên"):
            valid = local_times(events, "first_published_at").dropna().dt.date
            if not valid.empty:
                dates = st.date_input("Khoảng ngày", value=(valid.min(), valid.max()))
    all_days = filter_events(events, provinces, query, countries=countries, languages=languages)
    visible = filter_events(
        events, provinces, query, dates, countries=countries, languages=languages
    )
    st.caption(
        f"{snapshot['kind']} · mỗi sự kiện được ghép là một vụ theo nhận định của hệ thống. "
        "Đây là các vụ tìm thấy trong dữ liệu báo chí, không phải thống kê đầy đủ ngoài thực tế."
    )
    metrics("Toàn bộ thời gian", all_days)

    @st.fragment(run_every=2)
    def live_today():
        day = pd.Timestamp.now(tz="Asia/Ho_Chi_Minh").date()
        try:
            provisional = merged.provisional_today(merged.revisions()[0], day)
            st.session_state["provisional_display"] = (day, provisional)
        except (PyMongoError, RuntimeError):
            st.warning("Đang thử kết nối lại để cập nhật số vụ hôm nay.")
            cached = st.session_state.get("provisional_display")
            if cached is None or cached[0] != day:
                return
            provisional = cached[1]
        today_events = filter_events(
            provisional, provinces, query, countries=countries, languages=languages
        )
        metrics(f"Vụ được ghi nhận mới hôm nay · Provisional · {day:%d/%m/%Y}", today_events)

    live_today()
    st.caption(
        "Hôm nay và biểu đồ dùng ngày bài báo đầu tiên của vụ theo giờ Việt Nam, chưa phải ngày xảy ra tai nạn. "
        "Hai hàng tổng quan áp dụng bộ lọc địa lý, ngôn ngữ và từ khóa; khoảng ngày chỉ thu hẹp các mục bên dưới."
    )
    section = st.segmented_control(
        "Nội dung",
        ["Thống kê tai nạn", "Danh sách vụ tai nạn", "Cần xác minh", "Luồng dữ liệu"],
        default="Thống kê tai nạn",
        key="dashboard_section",
        selection_mode="single",
        width="stretch",
    )
    if section == "Thống kê tai nạn":
        st.subheader("Xu hướng vụ tai nạn theo ngày ghi nhận")
        recent, start, end = recent_year_events(visible, today)
        trend = event_periods(recent)
        st.caption(
            f"Một năm gần nhất · {start:%d/%m/%Y} – {end:%d/%m/%Y}. Các thống kê khác vẫn dùng toàn bộ dữ liệu theo bộ lọc."
        )
        if not trend.empty:
            trend.index.name = "Ngày"
            trend = trend.reset_index().rename(columns={"Sự kiện": "Vụ tai nạn"})
            st.altair_chart(
                alt.Chart(trend)
                .mark_area(
                    line={"color": "#168b88", "strokeWidth": 2},
                    color=alt.Gradient(
                        gradient="linear",
                        stops=[
                            alt.GradientStop(color="#168b88", offset=0),
                            alt.GradientStop(color="#eaf7f5", offset=1),
                        ],
                        x1=0,
                        y1=0,
                        x2=0,
                        y2=1,
                    ),
                )
                .encode(
                    x=alt.X(
                        "Ngày:T",
                        scale=alt.Scale(domain=[str(start), str(end)]),
                        axis=alt.Axis(format="%m/%Y"),
                        title=None,
                    ),
                    y=alt.Y("Vụ tai nạn:Q", axis=alt.Axis(tickMinStep=1)),
                    tooltip=[alt.Tooltip("Ngày:T", format="%d/%m/%Y"), "Vụ tai nạn:Q"],
                )
                .properties(height=270),
                width="stretch",
            )
        else:
            st.info("Chưa có sự kiện trong một năm gần nhất.")
        daily = event_periods(visible)
        if daily.empty:
            st.info("Chưa có vụ với ngày ghi nhận hợp lệ trong lựa chọn này.")
        else:
            st.subheader("Thương vong đã ghi nhận")
            period = st.radio(
                "Gộp số liệu theo",
                ["Ngày", "Tuần", "Tháng"],
                index=2 if (daily.index.max() - daily.index.min()).days > 90 else 0,
                horizontal=True,
                key="casualty_period",
            )
            casualties = daily[["Tử vong đã ghi nhận", "Bị thương đã ghi nhận"]]
            rule = {"Ngày": "D", "Tuần": "W-MON", "Tháng": "MS"}[period]
            casualties = casualties.resample(rule, label="left", closed="left").sum(min_count=1)
            casualties.index.name = "Bắt đầu kỳ"
            chart_data = casualties.reset_index().melt(
                id_vars="Bắt đầu kỳ", var_name="Chỉ tiêu", value_name="Số người"
            )
            chart_data["Kỳ"] = chart_data["Bắt đầu kỳ"].dt.strftime(
                "%m/%Y" if period == "Tháng" else "%d/%m/%Y"
            )
            chart = (
                alt.Chart(chart_data.dropna(subset=["Số người"]))
                .mark_bar(cornerRadiusTopLeft=3, cornerRadiusTopRight=3)
                .encode(
                    x=alt.X(
                        "Kỳ:N",
                        sort=casualties.index.strftime(
                            "%m/%Y" if period == "Tháng" else "%d/%m/%Y"
                        ).tolist(),
                        title=None,
                        axis=alt.Axis(labelAngle=-35, labelOverlap=True),
                    ),
                    xOffset=alt.XOffset("Chỉ tiêu:N"),
                    y=alt.Y(
                        "Số người:Q", title="Số người đã ghi nhận", axis=alt.Axis(tickMinStep=1)
                    ),
                    color=alt.Color(
                        "Chỉ tiêu:N",
                        scale=alt.Scale(
                            domain=["Tử vong đã ghi nhận", "Bị thương đã ghi nhận"],
                            range=["#dc6258", "#3699b8"],
                        ),
                        legend=alt.Legend(title=None, orient="top"),
                    ),
                    tooltip=[
                        alt.Tooltip("Kỳ:N", title="Kỳ bắt đầu"),
                        "Chỉ tiêu:N",
                        alt.Tooltip("Số người:Q", format=".0f"),
                    ],
                )
                .properties(height=300)
                .configure_view(strokeWidth=0)
            )
            st.altair_chart(chart, width="stretch")
            st.caption(
                "Ngày trống không chứng minh ngoài thực tế không có tai nạn. Thương vong thiếu dữ liệu được giữ trống."
            )
            st.download_button(
                "Tải thống kê theo ngày",
                daily.to_csv().encode("utf-8-sig"),
                "accident_daily.csv",
                "text/csv",
            )
        from news_platform.dashboard.world_map import render_world_map

        render_world_map(visible)
        left, right = st.columns(2)
        with left:
            st.subheader("Số vụ theo quốc gia")
            st.caption(
                "Quốc gia có thể được giả định theo nguồn báo khi bài thiếu địa danh; căn cứ được giữ trong bằng chứng của vụ. Chưa rõ không tính vào số quốc gia."
            )
            if not visible.empty:
                country_counts = (
                    visible["country"]
                    .fillna("Chưa rõ")
                    .value_counts()
                    .rename_axis("Quốc gia")
                    .reset_index(name="Vụ tai nạn")
                )
                st.altair_chart(
                    alt.Chart(country_counts.head(20))
                    .mark_bar(color="#168b88", cornerRadiusEnd=3)
                    .encode(
                        y=alt.Y("Quốc gia:N", sort="-x"),
                        x="Vụ tai nạn:Q",
                        tooltip=["Quốc gia:N", "Vụ tai nạn:Q"],
                    )
                    .properties(height=max(220, min(500, len(country_counts) * 28))),
                    width="stretch",
                )
        with right:
            st.subheader("Thống kê theo tỉnh / bang")
            if not visible.empty:
                grouped = visible.assign(country=visible.country.fillna("Chưa rõ")).groupby(
                    ["country", "locality_label"]
                )
                summary = grouped[["total_fatalities", "total_injuries"]].sum(min_count=1)
                summary.insert(0, "Số vụ", grouped.size())
                summary.index.names = ["Quốc gia", "Tỉnh / bang"]
                st.dataframe(
                    summary.reset_index()
                    .rename(
                        columns={
                            "total_fatalities": "Tử vong đã biết",
                            "total_injuries": "Bị thương đã biết",
                        }
                    )
                    .sort_values("Số vụ", ascending=False),
                    hide_index=True,
                    width="stretch",
                    height=390,
                )
    if section == "Danh sách vụ tai nạn":
        anchors = {
            row.event_id: getattr(row, "anchor_article_key", None) for row in visible.itertuples()
        }
        urls = representative_urls(
            anchors,
            snapshot["links"][["event_id", "article_key"]].itertuples(index=False, name=None),
            snapshot["articles"][["article_key", "url"]].itertuples(index=False, name=None),
        )
        visible = visible.assign(
            article_url=visible["event_id"].map(urls.get).astype("string")
        ).dropna(subset=["article_url"])
        st.subheader(f"{len(visible):,} vụ có bài đại diện")
        if visible.empty:
            st.info("Không có vụ nào có link bài đại diện theo bộ lọc hiện tại.")
        columns = [
            "country",
            "locality_label",
            "article_url",
            "incident_date",
            "languages",
            "vehicles_involved",
            "total_fatalities",
            "total_injuries",
            "first_published_at",
            "last_published_at",
            "article_count",
        ]
        page_size = 100
        page_count = (len(visible) + page_size - 1) // page_size
        page = st.selectbox("Trang danh sách", range(1, page_count + 1)) if page_count > 1 else 1
        page_start = (page - 1) * page_size
        listed = visible.iloc[page_start : page_start + page_size]
        table(listed, columns, "accident_events")
        st.download_button(
            "Tải danh sách vụ tai nạn",
            visible.filter(items=columns).to_csv(index=False).encode("utf-8-sig"),
            "accident_events.csv",
            "text/csv",
        )
        if not listed.empty:
            labels = [
                f"{i}. {row.locality_label} · {row.country if pd.notna(row.country) else 'Chưa rõ'} · {str(row.first_published_at)[:10]}"
                for i, row in enumerate(listed.itertuples(), page_start + 1)
            ]
            selected = st.selectbox(
                "Xem bằng chứng của vụ", range(len(labels)), format_func=labels.__getitem__
            )
            event_id = listed.iloc[selected]["event_id"]
            keys = snapshot["links"].loc[snapshot["links"]["event_id"] == event_id, "article_key"]
            members = snapshot["articles"][snapshot["articles"]["article_key"].isin(keys)].copy()

            if not members.empty:
                members["locality_label"] = members.apply(locality_label, axis=1)
            with st.expander(f"Nguồn tin và bằng chứng · {len(members)} bài", expanded=True):
                table(
                    members,
                    [
                        "title",
                        "source",
                        "language",
                        "country",
                        "country_method",
                        "publisher_country",
                        "locality_label",
                        "url",
                        "published_at",
                        "fatalities",
                        "injuries",
                    ],
                    "accident_evidence",
                )
            st.caption(
                "Nhiều bài có thể nói về cùng một vụ. Không cộng thương vong từ các bài này."
            )
    if section == "Cần xác minh":
        st.subheader("Thông tin cần xác minh trước khi thống kê thành vụ")
        st.caption(
            "Các bản tin chưa ghép được vào vụ được giữ riêng, chưa cộng vào số vụ hoặc thương vong ở tổng quan. "
            "Mục này dùng toàn kho, không áp dụng bộ lọc vụ tai nạn."
        )
        reviews = snapshot["reviews"]
        matching = reviews[reviews["review_category"] == "matching"]
        st.caption(
            f"{len(matching):,} bài chờ xác minh ghép vụ. Các bài chưa rõ hoặc ngoài phạm vi được tách ở bên dưới."
        )
        table(matching, ["title", "source", "language", "reasons", "url"], "accident_reviews")
        with st.expander("Bài trong Gold đang chờ chốt phạm vi"):
            table(
                reviews[reviews["review_category"] == "uncertain_scope"],
                ["title", "source", "language", "reasons", "url"],
                "gold_scope_reviews",
            )
        with st.expander("Bài ngoài phạm vi · không tính vào số vụ"):
            table(
                reviews[reviews["review_category"] == "outside_scope"],
                ["title", "source", "language", "reasons", "url"],
                "gold_excluded",
            )
        with st.expander("Tin chưa xác định thuộc phạm vi tai nạn"):
            if st.checkbox("Tải danh sách tin chưa rõ phạm vi"):
                try:
                    uncertain = merged.uncertain(merged.revisions()[0])
                except (PyMongoError, RuntimeError):
                    st.warning("Chưa đọc được danh sách tin. Hãy tải lại dashboard.")
                    return
                st.caption("Hiển thị tối đa 500 bài. Các bản ghi khác vẫn giữ trong kho.")
                table(uncertain, ["title", "source", "filter_reason", "link"], "uncertain_evidence")
    if section == "Luồng dữ liệu":
        st.subheader("Theo dõi xử lý dữ liệu nguồn")
        st.caption(
            "Các con số đầu luồng đếm bài/bản ghi; chỉ bước ghép sự kiện mới tạo số vụ. "
            "Số liệu toàn snapshot, không áp dụng bộ lọc vụ tai nạn."
        )
        try:
            counts = merged.counts(snapshot)
        except (PyMongoError, RuntimeError):
            st.warning(
                "Chưa đối chiếu được các bước xử lý với phiên bản Gold hiện tại. Hãy tải lại dashboard."
            )
            return
        if counts:
            stages = {
                "bronze": "Bronze · dữ liệu crawl",
                "silver": "Silver · bài duy nhất",
                "content_dedup": "Khử trùng nội dung",
                "filter": "Lọc phạm vi tai nạn",
                "extraction": "Trích xuất thông tin",
                "gold": "Gold · tổng hợp vụ",
                "streaming": "Streaming",
            }
            labels = {
                "records": "Số bản ghi",
                "snapshots": "Lần crawl",
                "sources": "Nguồn báo",
                "input": "Bài đầu vào",
                "retained": "Bài giữ lại",
                "duplicates": "Bài trùng",
                "accident": "Bài về tai nạn",
                "uncertain": "Bài chưa rõ phạm vi",
                "not_accident": "Bài bị loại",
                "articles": "Bài đã lưu",
                "events": "Vụ đã tạo",
                "event_articles": "Bài đã gắn vào vụ",
                "unassigned_articles": "Bài chưa gắn vào vụ",
                "pending_reviews": "Bản tin chờ xác minh",
                "receipts": "Bài đã tiếp nhận",
            }
            labels.update(
                candidates_retained="Nghi trùng vẫn giữ",
                saved_body_holds="Giữ lại do thân bài khác/thiếu",
                english="Bài tiếng Anh",
                vietnamese="Bài tiếng Việt",
                confirmed="Bài tai nạn đã qua lọc",
                input_matching="Bài vào matching",
                stored_reference_rows="Bản tham chiếu cũ lưu riêng · không thêm vào Gold",
            )
            rows = [
                {
                    "Giai đoạn": stages.get(stage, stage),
                    "Chỉ số": labels.get(key, key),
                    "Giá trị": str(value),
                }
                for stage, values in counts.items()
                if isinstance(values, dict)
                for key, value in values.items()
            ]
            st.dataframe(pd.DataFrame(rows), hide_index=True, width="stretch")
        else:
            st.info("Snapshot chưa có thống kê luồng xử lý.")
