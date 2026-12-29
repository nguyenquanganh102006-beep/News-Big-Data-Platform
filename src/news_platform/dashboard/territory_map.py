"""Count events against bundled country and ADM1 statistical boundaries."""

from collections import defaultdict
from functools import lru_cache
import copy, json, re, unicodedata
from pathlib import Path

import pandas as pd
import pydeck as pdk
import streamlit as st

ASSETS = Path(__file__).parents[1] / "config/map_boundaries"
COLORS = [
    [254, 229, 217, 235],
    [252, 174, 145, 235],
    [251, 106, 74, 235],
    [203, 24, 29, 235],
    [103, 0, 13, 235],
]
GRAY = [220, 226, 233, 200]
VIEWS = {
    "USA": (38, -97, 3),
    "VNM": (16, 106, 4.5),
    "IND": (22, 79, 3.7),
    "GBR": (55, -3, 4.7),
    "AUS": (-26, 134, 3.2),
    "CAN": (57, -106, 2.7),
    "IRL": (53, -8, 5.8),
    "UKR": (49, 32, 4.4),
    "ZWE": (-19, 29, 5.3),
    "EGY": (27, 30, 4.7),
}


def name_key(value):
    if value is None or pd.isna(value):
        return ""
    value = unicodedata.normalize("NFKD", str(value)).casefold().replace("đ", "d")
    value = "".join(c for c in value if not unicodedata.combining(c))
    value = re.sub(
        r"^(?:thanh pho\s+|tinh\s+|tp[. ]+|state of\s+|province of\s+|national capital territory of\s+)",
        "",
        value,
    )
    return re.sub(r"[^a-z0-9]+", "", value)


@lru_cache(maxsize=1)
def country_index():
    import geonamescache

    rows = geonamescache.GeonamesCache().get_countries()
    index = {}
    for code, row in rows.items():
        for alias in (code, row["iso3"], row["name"]):
            index[name_key(alias)] = row["iso3"]
    index.update({"vietnam": "VNM", "usa": "USA", "uk": "GBR"})
    return index, rows


@lru_cache(maxsize=12)
def boundaries(iso=None):
    return json.loads(
        (ASSETS / (f"{iso}.json" if iso else "world.json")).read_text(encoding="utf-8")
    )


@lru_cache(maxsize=10)
def region_aliases(iso):
    result = defaultdict(set)
    for feature in boundaries(iso)["features"]:
        p = feature["properties"]
        for alias in p["aliases"]:
            result[name_key(alias)].add(p["code"])
    return result


@lru_cache(maxsize=1)
def admin_names():
    metadata = json.loads((ASSETS.parent / "geonames_admin1.json").read_text(encoding="utf-8"))
    result = defaultdict(set)
    for code, name, ascii_name, _ in metadata["rows"]:
        result[code].update((name, ascii_name, code.split(".", 1)[-1]))
    return result


def region_code(row, iso):
    aliases = region_aliases(iso)
    observed = [row.get("province"), row.get("region")]
    observed = [v for v in observed if name_key(v)]
    matches = (
        set().union(*(aliases.get(name_key(value), set()) for value in observed))
        if observed
        else set()
    )
    if len(matches) == 1:
        return next(iter(matches))
    if observed or len(matches) > 1 or pd.isna(row.get("city")) or not str(row["city"]).strip():
        return None
    # A uniquely resolved city may identify its parent, never a guessed capital.
    from news_platform.dashboard.world_map import locate_city

    city = locate_city(row.get("country"), row.get("city"))
    if city:
        names = admin_names().get(city["countrycode"] + "." + city["admin1code"], set())
        matches = set().union(*(aliases.get(name_key(name), set()) for name in names))
        if len(matches) == 1:
            return next(iter(matches))
    return None


@st.cache_data(max_entries=6, show_spinner=False)
def territory_counts(events, iso=None):
    index, _ = country_index()
    counts = defaultdict(int)
    missing = 0
    eligible = 0
    # Resolve repeated locations once. Keep nulls so missing areas still count.
    fields = ["country", "province", "region", "city"] if iso else ["country"]
    places = events.reindex(columns=["event_id", *fields]).drop_duplicates("event_id")
    groups = (
        places.groupby(fields, dropna=False, observed=True, sort=False).size().reset_index(name="n")
    )
    for row in groups.to_dict("records"):
        country = index.get(name_key(row.get("country")))
        if iso and country != iso:
            continue
        eligible += row["n"]
        code = region_code(row, iso) if iso else country
        if code:
            counts[code] += row["n"]
        else:
            missing += row["n"]
    return dict(counts), missing, eligible


def fill_color(count):
    if not count:
        return GRAY
    return COLORS[sum(count >= threshold for threshold in (5, 20, 50, 200))]


def colored_features(counts, iso=None):
    data = copy.deepcopy(boundaries(iso))
    matched = 0
    for feature in data["features"]:
        p = feature["properties"]
        count = counts.get(p["code"])
        matched += count or 0
        p.update(
            events=count,
            color=fill_color(count),
            summary=f"{count:,} vụ đã ghi nhận" if count else "Chưa ghi nhận vụ trong lựa chọn này",
        )
    return data, matched


def render_territory_map(events):
    st.subheader("Bản đồ phân bố tai nạn")
    mode = st.radio(
        "Cấp bản đồ", ["Quốc gia", "Tỉnh / bang"], horizontal=True, key="territory_level"
    )
    if not (ASSETS / "manifest.json").exists():
        st.info("Chưa có bộ ranh giới. Chạy scripts/build_map_boundaries.py để chuẩn bị bản đồ.")
        return
    iso = None
    latitude, longitude, zoom = 20, 10, 0.7
    if mode == "Tỉnh / bang":
        metadata = json.loads((ASSETS / "manifest.json").read_text(encoding="utf-8"))
        countries, _ = country_index()
        available = sorted(
            {
                str(v)
                for v in events.country.dropna().unique()
                if countries.get(name_key(v)) in metadata["adm1"]
            }
        )
        if not available:
            st.info("Chưa có dữ liệu và ranh giới tỉnh/bang cho quốc gia trong bộ lọc.")
            return
        default = available.index("Vietnam") if "Vietnam" in available else 0
        country = st.selectbox(
            "Xem tỉnh / bang của quốc gia", available, index=default, key="territory_country"
        )
        iso = countries[name_key(country)]
        latitude, longitude, zoom = VIEWS.get(iso, (20, 10, 1.5))
    with st.spinner("Đang tổng hợp số vụ lên ranh giới…"):
        counts, missing, total = territory_counts(events, iso)
        data, mapped = colored_features(counts, iso)
    # Also account for an observed country missing from the world polygons.
    missing = total - mapped
    st.caption(
        f"{mapped:,}/{total:,} vụ tô được theo vùng · {missing:,} vụ thiếu/chưa khớp địa danh. "
        "Mỗi sự kiện tính một lần, không cộng số bài báo."
    )
    layer = pdk.Layer(
        "GeoJsonLayer",
        data,
        id="accident-territories",
        pickable=True,
        filled=True,
        stroked=True,
        get_fill_color="properties.color",
        get_line_color=[255, 255, 255, 210],
        line_width_min_pixels=0.7,
        auto_highlight=True,
        highlight_color=[255, 203, 70, 150],
    )
    layers = []
    if iso:
        layers.append(
            pdk.Layer(
                "GeoJsonLayer",
                boundaries(),
                id="world-context",
                pickable=False,
                filled=True,
                get_fill_color=[235, 239, 244, 180],
                get_line_color=[200, 210, 220, 200],
                stroked=True,
                line_width_min_pixels=0.4,
            )
        )
    layers.append(layer)
    st.pydeck_chart(
        pdk.Deck(
            layers=layers,
            map_style=None,
            initial_view_state=pdk.ViewState(latitude=latitude, longitude=longitude, zoom=zoom),
            tooltip={"text": "{properties.name}\n{properties.summary}"},
        ),
        height=490,
        width="stretch",
        key="territory_map_" + str(iso),
    )
    swatches = [
        '<span style="display:inline-block;width:16px;height:12px;background:rgb('
        + ",".join(map(str, color[:3]))
        + ');border-radius:3px;margin-right:5px"></span>'
        + label
        for color, label in zip(
            [GRAY, *COLORS], ["Chưa ghi nhận", "1–4", "5–19", "20–49", "50–199", "200+ vụ"]
        )
    ]
    st.markdown(" &nbsp; ".join(swatches), unsafe_allow_html=True)
    st.caption(
        "Màu đậm hơn = nhiều vụ hơn trong dữ liệu báo chí; thang màu cố định khi đổi bộ lọc. "
        "Màu xám không có nghĩa ngoài thực tế không có tai nạn. Quốc gia suy theo nguồn báo vẫn giữ dấu giả định trong bằng chứng."
    )
    if iso == "VNM":
        st.caption(
            "Tên tỉnh cũ được quy đổi về 34 tỉnh/thành theo sắp xếp năm 2025, chỉ tại lớp thống kê bản đồ; dữ liệu gốc được giữ nguyên. "
            "Hình dạng khái quát được gộp từ ranh giới nguồn, không phải bản đồ địa chính."
        )
    with st.expander("Số vụ theo vùng và nguồn ranh giới"):
        table = pd.DataFrame(
            [
                {"Vùng": f["properties"]["name"], "Số vụ": f["properties"]["events"]}
                for f in data["features"]
            ]
        )
        st.dataframe(
            table.sort_values("Số vụ", ascending=False, na_position="last"),
            hide_index=True,
            width="stretch",
            height=300,
        )
        st.markdown(
            "Ranh giới quốc gia: [Natural Earth](https://www.naturalearthdata.com/about/terms-of-use/) · "
            "Tỉnh/bang: [geoBoundaries gbOpen](https://www.geoboundaries.org/api.html)."
        )
        if iso:
            meta = json.loads((ASSETS / "manifest.json").read_text(encoding="utf-8"))["adm1"][iso]
            st.caption(
                f"Nguồn ADM1 biểu diễn năm {meta['source_year']} · giấy phép {meta['license']}. Ranh giới chỉ dùng cho trực quan thống kê."
            )
            st.link_button("Nguồn ranh giới gốc", meta["source_url"])
            if meta.get("reorganization_source"):
                st.link_button("Quy đổi tỉnh/thành Việt Nam", meta["reorganization_source"])
