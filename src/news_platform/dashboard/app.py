"""MongoDB Gold dashboard. Run with streamlit run src/news_platform/dashboard/app.py."""

import streamlit as st

st.set_page_config(page_title="Theo dõi tai nạn giao thông", page_icon="🚦", layout="wide")
st.markdown(
    """<style>
.stApp {background:#f6f8fc;color:#14263d}
[data-testid="stSidebar"] {background:#eaf0f8}
[data-testid="stMetric"] {background:white;border:1px solid #e0e6f0;border-radius:14px;padding:18px}
[data-testid="stMetricLabel"] {color:#53677f}
h1,h2,h3 {letter-spacing:-.035em}
.eyebrow {color:#167c80;font-weight:700;letter-spacing:.18em;font-size:12px}
.intro {color:#60718a;font-size:16px;margin-bottom:24px}
.block-container {max-width:1560px;padding-top:2rem}
[data-testid="stMetric"] {box-shadow:0 3px 14px #14263d05}
[data-testid="stDataFrame"], [data-testid="stVegaLiteChart"] {border-radius:12px;overflow:hidden}
button {transition:background-color .15s ease,box-shadow .15s ease}
@media (prefers-reduced-motion:reduce) {button {transition:none}}
</style>""",
    unsafe_allow_html=True,
)

LABELS = {
    "accident": "Tai nạn",
    "uncertain": "Cần xem xét",
    "not_accident": "Không phải tai nạn",
    "skipped_video": "Video thiếu nội dung",
}
REASONS = {
    "road_or_incident_evidence_incomplete": "Chưa đủ bằng chứng về đường bộ hoặc diễn biến vụ việc",
    "insufficient_rss_evidence": "Nội dung RSS chưa đủ để kết luận",
    "casualties_without_clear_cause": "Có thương vong nhưng chưa rõ nguyên nhân",
    "mixed_incident_report": "Bài trộn nhiều loại sự cố, cần xác minh phạm vi",
    "quotation_only_scope_unverified": "Chỉ có trích dẫn, chưa xác nhận được phạm vi",
    "mixed_primary_topics": "Bài trộn nhiều chủ đề chính",
    "conflicting_road_incident_scope": "Thông tin về phạm vi tai nạn đường bộ mâu thuẫn",
    "country_missing": "Thiếu quốc gia của hiện trường",
    "country_assumed_from_publisher": "Quốc gia mặc định theo nguồn báo",
    "publisher_country_conflicts_with_text": "Quốc gia của nguồn báo không khớp địa danh trong bài",
    "publisher_country_needs_geo_review": "Cần đối chiếu địa danh trước khi dùng quốc gia của nguồn báo",
    "region_or_city_missing": "Thiếu vùng/bang hoặc thành phố của hiện trường",
    "upstream_scope_uncertain": "Bộ lọc chưa xác nhận phạm vi tai nạn",
    "upstream_scope_excluded": "Ngoài phạm vi · không tính vào sự kiện",
    "source_content_conflict": "Nội dung nguồn có thông tin mâu thuẫn, cần kiểm tra",
    "scene_agrees_but_road_label_conflicts": "Trùng mốc km/phường/ngày nhưng tên đường khác nhau",
    "multiple_events_in_article": "Một bài chứa nhiều vụ, cần tách riêng",
    "video_without_body": "Trang video không có thân bài",
    "road_context_missing": "Chưa rõ phương tiện có tham gia giao thông đường bộ",
    "outside_road_scope": "Ngoài phạm vi đường bộ",
    "worksite_excluded": "Tai nạn thi công, ngoài giao thông đường bộ",
    "followup_excluded": "Bài chỉ cập nhật xử lý sau vụ việc, không thuộc phạm vi",
    "road_vehicle_fire": "Cháy phương tiện trên đường",
    "object_struck_road_vehicle": "Vật rơi đè phương tiện trên đường",
    "province_missing": "Thiếu tỉnh/thành",
    "missing_province": "Thiếu tỉnh/thành",
    "missing_incident_details": "Chưa nhận diện được diễn biến tai nạn",
    "ambiguous_province": "Có nhiều địa danh, chưa xác định hiện trường",
    "published_at_missing": "Thiếu ngày đăng",
    "missing_district": "Thiếu quận/huyện",
    "water_transport_scope": "Sự cố đường thủy cần xác nhận phạm vi",
    "vehicle_fire_scope": "Cháy phương tiện, chưa rõ có va chạm",
    "falling_object_vehicle_scope": "Vật rơi đè xe, chưa rõ trạng thái lưu thông",
    "insufficient_event_evidence": "Chưa đủ bằng chứng về vụ tai nạn",
    "ambiguous_or_insufficient_match": "Chưa chắc bài thuộc sự kiện nào",
}


def reason_text(value):
    text = str(value)
    for code, label in REASONS.items():
        text = text.replace(code, label)
    return text


def table(frame, columns=None, key=None):
    if frame.empty:
        st.info("Chưa có bản ghi phù hợp.")
        return
    if columns:
        frame = frame[[column for column in columns if column in frame]]
    frame = frame.copy()
    for column in ("reasons", "filter_reason"):
        if column in frame:
            frame[column] = frame[column].map(reason_text)
    if "accident_label" in frame:
        frame["accident_label"] = frame["accident_label"].map(LABELS)
    for column in ("language", "languages"):
        if column in frame:
            frame[column] = (
                frame[column]
                .fillna("")
                .map(
                    lambda value: " · ".join(
                        {"en": "Tiếng Anh", "vi": "Tiếng Việt"}.get(v, v)
                        for v in str(value).split(" | ")
                    )
                )
            )
    if "country_method" in frame:
        frame["country_method"] = frame["country_method"].map(
            lambda value: {
                "text_context": "Nội dung bài báo",
                "gazetteer_context": "Đối chiếu địa danh",
                "article_dateline": "Địa danh đầu bài",
                "publisher_default": "Mặc định theo nguồn báo",
            }.get(value, value)
        )
    st.dataframe(
        frame,
        hide_index=True,
        width="stretch",
        key=key,
        column_config={
            "url": st.column_config.LinkColumn("Mở bài báo", display_text="link"),
            "link": st.column_config.LinkColumn("Mở bài báo", display_text="link"),
            "article_url": st.column_config.LinkColumn("Bài đại diện", display_text="link"),
            "title": "Tiêu đề",
            "source": "Nguồn",
            "pub_date": "Ngày đăng",
            "accident_label": "Kết quả lọc",
            "filter_reason": "Lý do",
            "reasons": "Lý do cần xem xét",
            "locality_label": "Tỉnh/bang",
            "article_count": "Số bài",
            "country": "Quốc gia",
            "country_method": "Căn cứ quốc gia",
            "publisher_country": "Quốc gia của nguồn báo",
            "incident_date": "Ngày xảy ra (nếu biết)",
            "language": "Ngôn ngữ",
            "languages": "Ngôn ngữ nguồn tin",
            "vehicles_involved": "Phương tiện liên quan",
            "first_published_at": "Ghi nhận đầu tiên trên báo",
            "last_published_at": "Bài cập nhật gần nhất",
            "published_at": "Ngày đăng",
            "fatalities": "Tử vong trong bản tin",
            "injuries": "Bị thương trong bản tin",
            "total_fatalities": "Tử vong",
            "total_injuries": "Bị thương",
            "is_duplicate": "Bài trùng",
            "duplicate_of_article_key": "Bản gốc",
            "duplicate_similarity": st.column_config.NumberColumn("Độ tương đồng", format="%.3f"),
        },
    )


def main():
    from news_platform.dashboard.accidents import render

    render(table)


if __name__ == "__main__":
    main()
