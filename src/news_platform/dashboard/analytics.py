"""Dashboard client for the Phase 7 Analytics API."""

import json
import os
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import urlopen

import streamlit as st

from news_platform.analytics.integration.dashboard_adapter import PAGES
from news_platform.analytics.api import CAPABILITIES, CAPABILITY_PATH

REPORT_LABELS = {code: label for code, label in CAPABILITIES.items() if code != "C5"}
REPORT_LABELS.update(C2="Số vụ theo tỉnh / bang", C3="Thương vong theo tỉnh / bang")
REPORTS = f"Danh mục {len(REPORT_LABELS)} chỉ số"


def geography_rows(rows):
    """Combine disjoint API groups across cities and country attribution methods."""
    totals = Counter()
    for row in rows:
        country = (row.get("country") or "").strip() or "Chưa rõ"
        area = (row.get("province") or "").strip() or (row.get("region") or "").strip() or "Chưa rõ"
        totals[country, area] += row["events"]
    return [
        {"Quốc gia": country, "Tỉnh / bang": area, "Số vụ": count}
        for (country, area), count in totals.most_common()
    ]


def province_rows(rows):
    # C2 and C3 already contain separate rollups for every level.
    return [
        {
            "Quốc gia": row["iso"],
            "Tỉnh / bang": row["region"],
            "Số vụ": row["events"],
            **{k: v for k, v in row.items() if k.startswith(("deaths", "injuries"))},
        }
        for row in rows
        if row["level"] == "adm1"
    ]


class AnalyticsClient:
    def __init__(self, endpoint):
        self.endpoint = endpoint.rstrip("/")

    def get(self, path, **params):
        query = "?" + urlencode(params) if params else ""
        with urlopen(
            self.endpoint + path + query,
            timeout=120 if path.endswith(("/I2", "/pipeline", "/I1")) else 12,
        ) as response:
            return json.load(response)


def report_params(code):
    if code in ("B1", "B2"):
        return {
            "axis": st.selectbox("Trục thời gian", ["reported", "occurred"]),
            "grain": st.selectbox("Kỳ", ["month", "day", "week", "quarter", "year"]),
        }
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
            for field, label in (
                ("country", "Quốc gia"),
                ("source", "Nguồn báo"),
                ("language", "Ngôn ngữ"),
                ("vehicle", "Phương tiện"),
                ("start", "Từ ngày (YYYY-MM-DD)"),
                ("end", "Trước ngày (YYYY-MM-DD)"),
            ):
                value = st.text_input(label).strip()
                if value:
                    params[field] = value
            params["casualty"] = st.selectbox(
                "Thương vong", ["any", "positive", "missing", "confirmed_zero"]
            )
        params["limit"] = 20
        params["offset"] = 20 * (st.number_input("Trang kết quả", min_value=1, step=1) - 1)
        return params
    if code == "I2" and not st.button("Đọc các tệp Bronze đã công bố"):
        st.caption("Phép đo này đọc toàn bộ nội dung Bronze từ HDFS và có thể mất thời gian.")
        return None
    return {}


def render_map(rows):
    from news_platform.analytics.geo import boundaries, draw

    with TemporaryDirectory() as folder:
        world = Path(folder) / "world.svg"
        counts = {r["code"]: r["events"] for r in rows if r["level"] == "country"}
        draw(world, boundaries("world"), counts, "Số vụ theo quốc gia")
        st.image(world.read_text(encoding="utf8"))
        vn = {
            r["code"]: r["events"]
            for r in rows
            if r["level"] == "adm1" and r["iso"] == "VNM" and r["mapped"]
        }
        if vn:
            local = Path(folder) / "VNM.svg"
            draw(local, boundaries("VNM"), vn, "Số vụ theo đơn vị cấp tỉnh tại Việt Nam")
            st.image(local.read_text(encoding="utf8"))


def main():
    st.set_page_config(page_title="Phân tích tai nạn", layout="wide")
    st.title("Phân tích tai nạn giao thông")
    selected = st.sidebar.radio("Trang", [*PAGES, REPORTS])
    merged = Path("data_artifacts/phase7/sim124/merged.ready").exists()
    endpoint = "http://127.0.0.1:18086" if merged else "http://127.0.0.1:18084"
    client = AnalyticsClient(os.getenv("PHASE7_ANALYTICS_URL", endpoint))
    try:
        health = client.get("/health")
    except HTTPError as exc:
        st.error(
            "Không thể đọc MongoDB Gold. Kiểm tra kết nối MongoDB và replica set."
            if exc.code == 503
            else f"Analytics API trả về HTTP {exc.code}."
        )
        return
    except (URLError, TimeoutError):
        st.error("Không kết nối được Analytics API. Kiểm tra địa chỉ và trạng thái dịch vụ.")
        return
    st.caption(f"MongoDB Gold · Revision {health['revision']}")
    params = {}
    if selected == REPORTS:
        code = st.selectbox(
            "Chỉ số", list(REPORT_LABELS), format_func=lambda c: f"{c} · {REPORT_LABELS[c]}"
        )
        params = report_params(code)
        if params is None:
            return
        paths = [CAPABILITY_PATH + code]
    else:
        paths = PAGES[selected]
    for path in paths:
        try:
            event_list = path in ("/events/search", CAPABILITY_PATH + "H2")
            result = client.get(path, **({"dashboard": "1", **params} if event_list else params))
        except HTTPError as exc:
            if exc.code == 503:
                source = (
                    "HDFS Bronze"
                    if path in ("/analytics/crawl", CAPABILITY_PATH + "I2")
                    else "MongoDB Gold"
                )
                st.error(f"{path} · Không thể truy vấn {source}.")
            else:
                st.warning(f"{path} · API trả về HTTP {exc.code}")
            continue
        except (URLError, TimeoutError):
            st.warning(f"{path} · Không kết nối được API.")
            continue
        code = result.get("capability")
        st.subheader(
            "Quốc gia và tỉnh / bang"
            if path == "/analytics/geography"
            else REPORT_LABELS.get(code, path.rsplit("/", 1)[-1])
        )
        if code:
            st.caption(f"Đánh giá Phase 6 · {result['reference_status']}")
        if "total_records" in result and code not in ("C2", "C3"):
            st.caption(f"Đủ thông tin · {result['known_records']}/{result['total_records']}")
        items = result["result"]
        if path == "/analytics/geography":
            items = geography_rows(items)
        if code in ("C2", "C3"):
            items = province_rows(items)
            st.caption(
                f"Có tỉnh / bang · {sum(r['Số vụ'] for r in items)}/{result['total_records']} vụ"
            )
        if code == "C4":
            render_map(items)
        hidden = {"event_id", "city", "district", "ward", "road", "location_full"}
        if code == "H3":
            st.json({k: v for k, v in items["event"].items() if k not in hidden}, expanded=False)
            items = items["members"]
        if event_list or code in ("H1", "H3"):
            items = [{k: v for k, v in row.items() if k not in hidden} for row in items]
        if items:
            st.dataframe(
                [items] if isinstance(items, dict) else items,
                hide_index=True,
                column_config={
                    "article_url": st.column_config.LinkColumn("Bài đại diện", display_text="link"),
                    "url": st.column_config.LinkColumn("Bài báo", display_text="link"),
                    "country": "Quốc gia",
                    "province": "Tỉnh/bang",
                },
            )
        else:
            st.info("Chưa có bản ghi phù hợp.")
        revision = result["revision"]
        version = f"Phiên bản {revision}" if revision is not None else "Bronze độc lập"
        if code in ("C2", "C3"):
            st.caption(f"{version} · Chỉ tính các vụ đã xác định được tỉnh / bang.")
        else:
            st.caption(f"{version} · {result.get('data_semantics', '')}")
        if code == "C2":
            st.caption(
                "Một số quốc gia được suy từ nguồn báo. Mức độ đưa tin khác nhau giữa các nước."
            )
        else:
            for limitation in result.get("limitations", ()):
                st.caption(limitation)


if __name__ == "__main__":
    main()
