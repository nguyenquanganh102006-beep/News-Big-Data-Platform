"""Event-first dashboard; articles are evidence, never accident counts."""

import pandas as pd
import altair as alt
import streamlit as st
import json
from pathlib import Path
from datetime import datetime, timezone

from news_platform.common.local_files import input_path_for
from news_platform.common.local_orc import read_frame
from news_platform import config
from news_platform.dashboard.article_links import representative_urls
from news_platform.dashboard.data import (
    discover_datasets,
    discover_databases,
    read_dashboard_database,
    load_pipeline_counts,
)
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

    phase7 = Path(config.DATA_DIR).resolve().parent / "data_artifacts/phase7"
    has_merged = (phase7 / "sim124/merged.ready").is_file()

    @st.fragment(run_every=10)
    def watch_snapshot():
        pointer = Path(config.DATA_DIR).resolve().parent / "data_artifacts/dashboard_current.json"
        if not pointer.exists():
            pointer = Path(config.DATA_DIR) / "dashboard_current.json"
        stamp = pointer.stat().st_mtime_ns if pointer.exists() else None
        if has_merged and st.session_state.get("active_merged"):
            try:
                stamp = (stamp, merged.revisions())
            except Exception:
                return
        key = "snapshot_stamp_" + str(pointer)
        previous = st.session_state.get(key)
        st.session_state[key] = stamp
        if previous is not None and previous != stamp:
            st.rerun()

    root = next(iter(discover_datasets(config.DATA_DIR).values()))
    manifest_path = root / "manifest.json"
    manifest = (
        json.loads(manifest_path.read_text(encoding="utf-8")) if manifest_path.exists() else {}
    )
    databases = discover_databases(root)
    with st.sidebar:
        st.markdown("### Theo dõi tai nạn")
        st.caption("Toàn bộ lịch sử trong bản dữ liệu hiện hành")
        # Prefer the reconciled batch view. Never concatenate overlapping stores.
        batch_lagging = manifest.get("architecture") == "A2" and manifest.get(
            "batch_revision", -1
        ) < manifest.get("revision", 0)
        preferred = manifest.get("serving") or ("streaming" if batch_lagging else "batch")
        names = sorted(databases, key=lambda name: (preferred not in name, name))
        if has_merged:
            names.insert(0, "Merged")
        selected = (
            st.selectbox("Kho tai nạn", names, key="event_store_" + root.name) if names else None
        )
        use_merged = selected == "Merged"
        st.session_state["active_merged"] = use_merged
        if preferred == "merged" or use_merged:
            st.caption("Kết quả Batch và các bài mới đang chờ đối soát.")
        else:
            st.caption(
                "Batch là kết quả tổng hợp; Streaming là kết quả tạm thời. Hai kho được xem riêng để tránh đếm trùng."
            )
        if st.button("Đọc lại dashboard", width="stretch"):
            st.rerun()
    watch_snapshot()
    st.title("Theo dõi tai nạn giao thông")
    st.markdown("Số vụ, thương vong và địa phương — từ các sự kiện đã được hệ thống tổng hợp.")
    if not use_merged and manifest.get("architecture") == "A2":
        st.caption(
            f"A2 · Kafka → Python/Polars → DuckDB · snapshot {manifest.get('published_at', '')} · tự kiểm tra bản mới mỗi 10 giây."
        )
        if batch_lagging and preferred == "merged":
            st.info("Đã bổ sung bài mới vào lịch sử. Batch sẽ đối soát theo lịch.")
        elif batch_lagging:
            st.info(
                "Streaming đã có dữ liệu mới hơn kỳ batch gần nhất. Dashboard ưu tiên kho tạm thời; batch sẽ đối soát theo lịch."
            )
        status_path = Path(config.DATA_DIR).resolve().parent / "data_artifacts/a2/live_status.json"
        if status_path.exists():
            live = json.loads(status_path.read_text(encoding="utf-8"))
            beat = datetime.fromisoformat(live["heartbeat_at"])
            fresh = (datetime.now(timezone.utc) - beat).total_seconds() < 90
            state = live.get("phase", "unknown")
            text = (
                "đang hoạt động"
                if fresh and state not in ("stopped", "retrying")
                else "đang chờ/đã dừng hoặc cần kiểm tra"
            )
            st.caption(
                f"Dịch vụ: {text} · bước {state} · Kafka đã lưu {live.get('counts', {}).get('messages', 0):,} message."
            )
            if live.get("error"):
                st.warning(f"A2 đang thử lại, chưa bỏ qua dữ liệu lỗi: {live['error']}")
        crawl_path = status_path.with_name("last_crawl.json")
        if crawl_path.exists():
            crawl = json.loads(crawl_path.read_text(encoding="utf-8"))
            st.caption(
                f"Đợt crawl gần nhất: {len(crawl.get('sources', {}))}/{len(config.RSS_SOURCES)} nguồn thành công · {crawl.get('records', 0):,} bản ghi."
            )
            if crawl.get("errors"):
                st.warning("Nguồn đang chờ thử lại: " + ", ".join(crawl["errors"]))
    elif not use_merged and manifest.get("architecture") == "bilingual-reviewed-silver":
        st.caption(
            f"Dữ liệu Anh–Việt đã đối soát · cập nhật {manifest.get('published_at', '')} · xem toàn bộ lịch sử."
        )
    if not selected:
        st.info(
            "Chưa có kho sự kiện. Chạy luồng xử lý và xuất bản dữ liệu để xem thống kê tai nạn."
        )
        return
    try:
        snapshot = (
            merged.snapshot(merged.revisions())
            if use_merged
            else read_dashboard_database(databases[selected])
        )
    except Exception as error:
        st.error(f"Chưa đọc được kho tai nạn: {error}")
        return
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
    today = pd.Timestamp.now(tz="Asia/Ho_Chi_Minh").date()
    today_events = all_days[local_times(all_days, "first_published_at").dt.date.eq(today)]
    st.caption(
        f"{snapshot['kind']} · mỗi sự kiện được ghép là một vụ theo nhận định của hệ thống. "
        "Đây là các vụ tìm thấy trong dữ liệu báo chí, không phải thống kê đầy đủ ngoài thực tế."
    )
    metrics("Toàn bộ thời gian", all_days)
    metrics(f"Vụ được ghi nhận mới hôm nay · {today:%d/%m/%Y}", today_events)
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
        st.subheader(f"{len(visible):,} vụ tai nạn")
        anchors = {
            row.event_id: getattr(row, "anchor_article_key", None) for row in visible.itertuples()
        }
        urls = representative_urls(
            anchors,
            snapshot["links"][["event_id", "article_key"]].itertuples(index=False, name=None),
            snapshot["articles"][["article_key", "url"]].itertuples(index=False, name=None),
        )
        visible = visible.assign(article_url=visible["event_id"].map(urls.get).astype("string"))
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
        table(visible, columns, "accident_events")
        st.download_button(
            "Tải danh sách vụ tai nạn",
            visible.filter(items=columns).to_csv(index=False).encode("utf-8-sig"),
            "accident_events.csv",
            "text/csv",
        )
        if not visible.empty:
            labels = [
                f"{i}. {row.locality_label} · {row.country if pd.notna(row.country) else 'Chưa rõ'} · {str(row.first_published_at)[:10]}"
                for i, row in enumerate(visible.itertuples(), 1)
            ]
            selected = st.selectbox(
                "Xem bằng chứng của vụ", range(len(labels)), format_func=labels.__getitem__
            )
            event_id = visible.iloc[selected]["event_id"]
            keys = snapshot["links"].loc[snapshot["links"]["event_id"] == event_id, "article_key"]
            members = snapshot["articles"][snapshot["articles"]["article_key"].isin(keys)].copy()
            from news_platform.dashboard.data import locality_label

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
                import polars as pl

                path = input_path_for(root / "articles.orc")
                if use_merged or path.exists():
                    uncertain = (
                        merged.uncertain()
                        if use_merged
                        else read_frame(
                            path,
                            columns=["accident_label", "title", "source", "filter_reason", "link"],
                        )
                        .filter(pl.col("accident_label") == "uncertain")
                        .select("title", "source", "filter_reason", "link")
                        .head(500)
                        .to_pandas()
                    )
                    st.caption("Hiển thị tối đa 500 bài; các bản ghi khác vẫn giữ trong kho.")
                    table(
                        uncertain,
                        ["title", "source", "filter_reason", "link"],
                        "uncertain_evidence",
                    )
    if section == "Luồng dữ liệu":
        st.subheader("Theo dõi xử lý dữ liệu nguồn")
        st.caption(
            "Các con số đầu luồng đếm bài/bản ghi; chỉ bước ghép sự kiện mới tạo số vụ. "
            "Số liệu toàn snapshot, không áp dụng bộ lọc vụ tai nạn."
        )
        counts = merged.counts(snapshot, phase7) if use_merged else load_pipeline_counts(root)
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
