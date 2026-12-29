"""Offline city-level accident map. Unresolved locations remain unplotted."""

from collections import defaultdict
from functools import lru_cache
import json
from pathlib import Path
import unicodedata

import pandas as pd
import pydeck as pdk
import streamlit as st


def normalized(value):
    if value is None or pd.isna(value):
        return ""
    text = unicodedata.normalize("NFKD", str(value)).casefold().replace("đ", "d")
    return " ".join("".join(c for c in text if not unicodedata.combining(c)).split())


@lru_cache(maxsize=1)
def city_index():
    import geonamescache

    gc = geonamescache.GeonamesCache(min_city_population=1000)
    countries = {normalized(r["name"]): code for code, r in gc.get_countries().items()}
    countries.update({"vietnam": "VN", "viet nam": "VN", "usa": "US", "uk": "GB"})
    cities = gc.get_cities()
    names = defaultdict(set)
    regions = defaultdict(set)
    for key, city in cities.items():
        for name in [city["name"], *city.get("alternatenames", [])]:
            names[(city["countrycode"], normalized(name))].add(key)
    metadata = json.loads(
        (Path(__file__).parents[1] / "config/geonames_admin1.json").read_text(encoding="utf-8")
    )
    for code, name, ascii_name, _ in metadata["rows"]:
        country, admin = code.split(".", 1)
        for alias in [name, ascii_name, admin]:
            regions[(country, normalized(alias))].add(admin)
    return countries, cities, names, regions


VN_CITIES = {
    "ha noi": "Hà Nội",
    "tp ho chi minh": "Ho Chi Minh City",
    "ho chi minh": "Ho Chi Minh City",
    "hai phong": "Haiphong",
    "da nang": "Da Nang",
    "can tho": "Can Tho",
    "hue": "Hue",
}


def locate_city(country, city, region=None, province=None):
    countries, cities, names, regions = city_index()
    code = countries.get(normalized(country))
    if not code:
        return None
    name = normalized(city)
    # Only explicitly named municipalities, never a province's capital.
    if not name and code == "VN":
        name = normalized(VN_CITIES.get(normalized(province), ""))
    if code == "VN" and name == "hanoi" and "ha noi" in (normalized(region), normalized(province)):
        name = "ha noi"
    if not name:
        return None
    candidates = names.get((code, name), set())
    region_name = normalized(region)
    if region_name and code != "VN":
        admins = regions.get((code, region_name), set())
        if not admins:
            return None
        candidates = {key for key in candidates if cities[key]["admin1code"] in admins}
    if len(candidates) != 1:
        return None
    return cities[next(iter(candidates))]


@st.cache_data(max_entries=4, show_spinner=False)
def city_counts(events):
    rows = []
    for row in events.drop_duplicates("event_id").to_dict("records"):
        city = locate_city(
            row.get("country"), row.get("city"), row.get("region"), row.get("province")
        )
        if city:
            rows.append(
                dict(
                    city_id=city["geonameid"],
                    city=city["name"],
                    country=row["country"],
                    longitude=float(city["longitude"]),
                    latitude=float(city["latitude"]),
                )
            )
    columns = ["city_id", "city", "country", "longitude", "latitude", "events"]
    if not rows:
        return pd.DataFrame(columns=columns), len(events.drop_duplicates("event_id"))
    counts = (
        pd.DataFrame(rows)
        .groupby(columns[:-1], as_index=False)
        .size()
        .rename(columns={"size": "events"})
    )
    return counts.sort_values("events", ascending=False), len(
        events.drop_duplicates("event_id")
    ) - len(rows)


def render_world_map(events):
    from news_platform.dashboard.territory_map import render_territory_map

    render_territory_map(events)


def render_city_map(events):
    st.subheader("Bản đồ tai nạn theo thành phố")
    counts, unmapped = city_counts(events)
    st.caption(
        f"{int(counts.events.sum()) if not counts.empty else 0:,} vụ tại {len(counts):,} thành phố lên bản đồ · "
        f"{unmapped:,} vụ chưa đủ địa danh/tọa độ hoặc còn trùng tên. Bản đồ áp dụng các bộ lọc đang chọn."
    )
    if counts.empty:
        st.info("Chưa xác định chắc chắn tọa độ thành phố trong lựa chọn này.")
        return
    counts = counts.copy()
    # Shared absolute scale: filtering cannot make a one-event city look like
    # a high-count city. Saturation caps at 50; hover preserves exact counts.
    counts["color"] = counts.events.map(
        lambda n: [
            int(254 - 114 * min(n / 50, 1)),
            int(224 - 195 * min(n / 50, 1)),
            int(210 - 184 * min(n / 50, 1)),
            220,
        ]
    )
    counts["radius"] = counts.events.map(lambda n: 4 + min(n, 50) ** 0.5 * 2)
    layer = pdk.Layer(
        "ScatterplotLayer",
        counts,
        get_position="[longitude, latitude]",
        get_fill_color="color",
        get_radius="radius",
        radius_units="pixels",
        radius_min_pixels=5,
        radius_max_pixels=20,
        pickable=True,
        stroked=True,
        get_line_color=[255, 255, 255, 210],
        line_width_min_pixels=1,
        auto_highlight=True,
    )
    st.pydeck_chart(
        pdk.Deck(
            layers=[layer],
            initial_view_state=pdk.ViewState(latitude=20, longitude=20, zoom=0.7),
            map_style="https://basemaps.cartocdn.com/gl/positron-gl-style/style.json",
            tooltip={"text": "{city}, {country}\n{events} vụ tai nạn"},
        ),
        height=470,
        width="stretch",
        key="world_accident_map",
    )
    st.markdown(
        "🟠 **Ít vụ** → 🔴 **Nhiều vụ** · Màu và kích thước tăng theo số vụ (thang cố định 1–50+)."
    )
    st.caption(
        "Vị trí là tâm thành phố để thống kê, không phải tọa độ chính xác của hiện trường. "
        "Không đặt các vụ chỉ biết quốc gia/tỉnh vào thủ đô. Tọa độ: GeoNames (CC BY 4.0); nền bản đồ: CARTO / OpenStreetMap."
    )
    with st.expander("Xem số vụ theo thành phố trên bản đồ"):
        st.dataframe(
            counts[["country", "city", "events"]].rename(
                columns={"country": "Quốc gia", "city": "Thành phố", "events": "Số vụ"}
            ),
            hide_index=True,
            width="stretch",
        )
