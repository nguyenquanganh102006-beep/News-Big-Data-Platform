"""Page registry for a future Streamlit consumer. Does not start or patch Streamlit."""

PAGES = {
    "Tổng quan": ("/analytics/overview", "/analytics/comparison"),
    "Phân tích thời gian": ("/analytics/time-series",),
    "Bản đồ và địa lý": ("/analytics/geography",),
    "Mức độ nghiêm trọng": ("/analytics/severity",),
    "Nguồn tin": ("/analytics/sources",),
    "Tìm kiếm sự kiện": ("/events/search",),
    "Chất lượng dữ liệu": ("/analytics/data-quality",),
    "Thống kê hệ thống": ("/analytics/pipeline", "/analytics/crawl"),
}


def page(service, title, **params):
    """Pass through coverage and limitations without summing across cards."""
    cards = {}
    for path in PAGES[title]:
        if path == "/analytics/comparison" and any(k in params for k in ("start", "end", "axis")):
            continue  # Never compare a sliced period with a complete prior period.
        cards[path] = service.get(path, **params)
    return cards
