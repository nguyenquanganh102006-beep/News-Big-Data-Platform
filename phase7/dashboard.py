"""Dashboard client for the Phase 7 Analytics API."""
import json
import os
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import urlopen

import streamlit as st

from phase6.integration.dashboard_adapter import PAGES


class AnalyticsClient:
    def __init__(self, endpoint):
        self.endpoint = endpoint.rstrip("/")

    def get(self, path, **params):
        query = "?" + urlencode(params) if params else ""
        with urlopen(self.endpoint + path + query, timeout=8) as response:
            return json.load(response)


def main():
    st.set_page_config(page_title="Phân tích tai nạn", layout="wide")
    st.title("Phân tích tai nạn giao thông")
    selected = st.sidebar.radio("Trang", list(PAGES))
    client = AnalyticsClient(os.getenv("PHASE7_ANALYTICS_URL", "http://127.0.0.1:8084"))
    try:
        health = client.get("/health")
    except (HTTPError, URLError, TimeoutError):
        st.warning("Bản chiếu phân tích chưa sẵn sàng.")
        return
    st.caption(f"Phiên bản dữ liệu {health['revision']} · cập nhật {health['last_success']}")
    if health.get("revision_gap", 0):
        st.warning(f"Bản chiếu chậm {health['revision_gap']} phiên bản so với MongoDB.")
    for path in PAGES[selected]:
        try:
            result = client.get(path)
        except HTTPError as exc:
            st.warning(f"{path} · API trả về HTTP {exc.code}")
            continue
        except (URLError, TimeoutError):
            st.warning(f"{path} · Không kết nối được API.")
            continue
        st.subheader(path.rsplit("/", 1)[-1])
        items = result["result"]
        if isinstance(items, dict):
            items = [items]
        st.dataframe(items, hide_index=True)
        st.caption(f"Phiên bản {result['revision']} · {result.get('data_semantics', '')}")
        for limitation in result.get("limitations", ()):
            st.caption(limitation)


if __name__ == "__main__":
    main()
