"""Dashboard client for the Phase 7 Analytics API."""
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import urlopen

import streamlit as st

from phase6.integration.dashboard_adapter import PAGES
from phase7.analytics import CAPABILITIES, CAPABILITY_PATH

REPORTS = "Danh mục 28 chỉ số"


class AnalyticsClient:
    def __init__(self, endpoint):
        self.endpoint = endpoint.rstrip("/")

    def get(self, path, **params):
        query = "?" + urlencode(params) if params else ""
        with urlopen(self.endpoint + path + query, timeout=90 if path.endswith("/I2") else 12) as response:
            return json.load(response)


def report_params(code):
    if code in ("B1", "B2"):
        return {"axis": st.selectbox("Trục thời gian", ["reported", "occurred"]),
                "grain": st.selectbox("Kỳ", ["month", "day", "week", "quarter", "year"])}
    if code == "A5":
        return {"mode": st.selectbox("So sánh", ["elapsed", "complete"])}
    if code == "H3":
        value = st.text_input("Mã sự kiện từ kết quả tìm kiếm").strip()
        return {"event_id": value} if value else None
    if code in ("H1", "H2"):
        params = {}
        term = st.text_input("Từ khóa", max_chars=256).strip()
        if term:
            params.update(term=term, fold=str(st.checkbox("Bỏ dấu khi tìm")).lower())
        elif code == "H1":
            return None
        if code == "H2":
            for field, label in (("country", "Quốc gia"), ("city", "Thành phố"), ("source", "Nguồn báo"),
                                 ("language", "Ngôn ngữ"), ("vehicle", "Phương tiện"),
                                 ("start", "Từ ngày (YYYY-MM-DD)"), ("end", "Trước ngày (YYYY-MM-DD)")):
                value = st.text_input(label).strip()
                if value:
                    params[field] = value
            params["casualty"] = st.selectbox("Thương vong", ["any", "positive", "missing", "confirmed_zero"])
        params["limit"] = 20
        params["offset"] = 20 * (st.number_input("Trang kết quả", min_value=1, step=1) - 1)
        return params
    if code == "I2" and not st.button("Đọc các tệp Bronze đã công bố"):
        st.caption("Phép đo này đọc toàn bộ nội dung Bronze từ HDFS và có thể mất thời gian.")
        return None
    return {}


def render_map(code, rows):
    from phase6.geo import boundaries, draw

    with TemporaryDirectory() as folder:
        world = Path(folder) / "world.svg"
        if code == "C4":
            counts = {r["code"]: r["events"] for r in rows if r["level"] == "country"}
            draw(world, boundaries("world"), counts, "Số vụ theo quốc gia")
            st.image(world.read_text(encoding="utf8"))
            vn = {r["code"]: r["events"] for r in rows
                  if r["level"] == "adm1" and r["iso"] == "VNM" and r["mapped"]}
            if vn:
                local = Path(folder) / "VNM.svg"
                draw(local, boundaries("VNM"), vn, "Số vụ theo tỉnh, thành Việt Nam")
                st.image(local.read_text(encoding="utf8"))
        elif rows:
            draw(world, boundaries("world"), {}, "Số vụ theo tâm thành phố", rows)
            st.image(world.read_text(encoding="utf8"))


def main():
    st.set_page_config(page_title="Phân tích tai nạn", layout="wide")
    st.title("Phân tích tai nạn giao thông")
    selected = st.sidebar.radio("Trang", [*PAGES, REPORTS])
    client = AnalyticsClient(os.getenv("PHASE7_ANALYTICS_URL", "http://127.0.0.1:18084"))
    try:
        health = client.get("/health")
    except HTTPError as exc:
        st.error("Không thể đọc MongoDB Gold. Kiểm tra kết nối MongoDB và replica set."
                 if exc.code == 503 else f"Analytics API trả về HTTP {exc.code}.")
        return
    except (URLError, TimeoutError):
        st.error("Không kết nối được Analytics API. Kiểm tra địa chỉ và trạng thái dịch vụ.")
        return
    st.caption(f"MongoDB Gold · Revision {health['revision']}")
    params = {}
    if selected == REPORTS:
        code = st.selectbox("Chỉ số", list(CAPABILITIES), format_func=lambda c: f"{c} · {CAPABILITIES[c]}")
        params = report_params(code)
        if params is None:
            return
        paths = [CAPABILITY_PATH + code]
    else:
        paths = PAGES[selected]
    for path in paths:
        try:
            result = client.get(path, **params)
        except HTTPError as exc:
            if exc.code == 503:
                source = "HDFS Bronze" if path in ("/analytics/crawl", CAPABILITY_PATH + "I2") else "MongoDB Gold"
                st.error(f"{path} · Không thể truy vấn {source}.")
            else:
                st.warning(f"{path} · API trả về HTTP {exc.code}")
            continue
        except (URLError, TimeoutError):
            st.warning(f"{path} · Không kết nối được API.")
            continue
        code = result.get("capability")
        st.subheader(CAPABILITIES.get(code, path.rsplit("/", 1)[-1]))
        if code:
            st.caption(f"Đánh giá Phase 6 · {result['reference_status']}")
        if "total_records" in result:
            st.caption(f"Đủ thông tin · {result['known_records']}/{result['total_records']}")
        items = result["result"]
        if code in ("C4", "C5"):
            render_map(code, items)
        if code == "H3":
            st.json(items["event"], expanded=False)
            items = items["members"]
        if items:
            st.dataframe([items] if isinstance(items, dict) else items, hide_index=True)
        else:
            st.info("Chưa có bản ghi phù hợp.")
        revision = result["revision"]
        version = f"Phiên bản {revision}" if revision is not None else "Bronze độc lập"
        st.caption(f"{version} · {result.get('data_semantics', '')}")
        for limitation in result.get("limitations", ()):
            st.caption(limitation)


if __name__ == "__main__":
    main()
