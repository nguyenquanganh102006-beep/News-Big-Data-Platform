"""Fetch attributed boundary assets once; dashboard rendering stays offline."""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import hashlib, json, re, time, unicodedata
from pathlib import Path
import requests

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "src/news_platform/config/map_boundaries"
CACHE = ROOT / "data_artifacts/map_boundaries"
VN_SOURCE = "https://xaydungchinhsach.chinhphu.vn/chi-tiet-34-don-vi-hanh-chinh-cap-tinh-tu-12-6-2025-119250612141845533.htm"
# Each old unit belongs to exactly one present-day statistical region.
VN_GROUPS = {
    "Tuyên Quang": ["Tuyên Quang", "Hà Giang"],
    "Lào Cai": ["Lào Cai", "Yên Bái"],
    "Thái Nguyên": ["Thái Nguyên", "Bắc Kạn"],
    "Phú Thọ": ["Phú Thọ", "Vĩnh Phúc", "Hòa Bình"],
    "Bắc Ninh": ["Bắc Ninh", "Bắc Giang"],
    "Hưng Yên": ["Hưng Yên", "Thái Bình"],
    "Hải Phòng": ["Hải Phòng", "Hải Dương"],
    "Ninh Bình": ["Ninh Bình", "Nam Định", "Hà Nam"],
    "Quảng Trị": ["Quảng Trị", "Quảng Bình"],
    "Đà Nẵng": ["Đà Nẵng", "Quảng Nam"],
    "Quảng Ngãi": ["Quảng Ngãi", "Kon Tum"],
    "Gia Lai": ["Gia Lai", "Bình Định"],
    "Khánh Hòa": ["Khánh Hòa", "Ninh Thuận"],
    "Lâm Đồng": ["Lâm Đồng", "Đắk Nông", "Bình Thuận"],
    "Đắk Lắk": ["Đắk Lắk", "Phú Yên"],
    "TP Hồ Chí Minh": ["Ho Chi Minh", "Bà Rịa–Vũng Tàu", "Bình Dương", "Côn Đảo"],
    "Đồng Nai": ["Đồng Nai", "Bình Phước"],
    "Tây Ninh": ["Tây Ninh", "Long An"],
    "Cần Thơ": ["Cần Thơ", "Sóc Trăng", "Hậu Giang"],
    "Vĩnh Long": ["Vĩnh Long", "Bến Tre", "Trà Vinh"],
    "Đồng Tháp": ["Đồng Tháp", "Tiền Giang"],
    "Cà Mau": ["Cà Mau", "Bạc Liêu"],
    "An Giang": ["An Giang", "Kiên Giang"],
    "Hà Nội": ["Hà Nội"],
    "Huế": ["Thừa Thiên Huế"],
    "Cao Bằng": ["Cao Bằng"],
    "Điện Biên": ["Điện Biên"],
    "Hà Tĩnh": ["Hà Tĩnh"],
    "Lai Châu": ["Lai Châu"],
    "Lạng Sơn": ["Lạng Sơn"],
    "Nghệ An": ["Nghệ An"],
    "Quảng Ninh": ["Quảng Ninh"],
    "Thanh Hóa": ["Thanh Hóa"],
    "Sơn La": ["Sơn La"],
}


def key(value):
    text = unicodedata.normalize("NFKD", value).casefold().replace("đ", "d")
    return re.sub(r"[^a-z0-9]+", "", text)


def fetch(url):
    for attempt in range(4):
        try:
            response = requests.get(url, timeout=(10, 90))
            response.raise_for_status()
            return response.json()
        except requests.RequestException:
            if attempt == 3:
                raise
            time.sleep(attempt + 1)


def write(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    # Round geometry coordinates to reduce bundled/browser payload.
    text = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    path.write_text(text, encoding="utf-8")
    return hashlib.sha256(path.read_bytes()).hexdigest()


def coordinates(value):
    if isinstance(value, list):
        return [coordinates(v) for v in value]
    return round(value, 4) if isinstance(value, float) else value


def region(iso):
    metadata_path = CACHE / f"{iso}_metadata.json"
    source_path = CACHE / f"{iso}_source.json"
    if metadata_path.exists() and source_path.exists():
        metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
        source = json.loads(source_path.read_text(encoding="utf-8"))
    else:
        metadata = fetch(f"https://www.geoboundaries.org/api/current/gbOpen/{iso}/ADM1/")
        source = fetch(metadata["simplifiedGeometryGeoJSON"])
        write(metadata_path, metadata)
        write(source_path, source)
    features = []
    if iso == "VNM":
        from shapely.geometry import shape, mapping
        from shapely import union_all, make_valid

        by_name = {key(f["properties"]["shapeName"]): f for f in source["features"]}
        used = []
        for name, aliases in VN_GROUPS.items():
            pieces = [by_name[key(alias)] for alias in aliases]
            used.extend(key(alias) for alias in aliases)
            geometry = union_all([make_valid(shape(f["geometry"])) for f in pieces])
            if geometry.geom_type == "GeometryCollection":
                geometry = union_all(
                    [
                        part
                        for part in geometry.geoms
                        if part.geom_type in ("Polygon", "MultiPolygon")
                    ]
                )
            if name == "TP Hồ Chí Minh":
                aliases = [
                    *aliases,
                    "Hồ Chí Minh",
                    "Ho Chi Minh City",
                    "TP HCM",
                    "TPHCM",
                    "Thành phố Hồ Chí Minh",
                ]
            features.append(
                dict(
                    type="Feature",
                    properties=dict(code="VNM-" + key(name), name=name, aliases=[name, *aliases]),
                    geometry=dict(mapping(geometry)),
                )
            )
        assert len(features) == 34 and len(used) == len(set(used)) == len(source["features"])
    else:
        for feature in source["features"]:
            p = feature["properties"]
            code = p.get("shapeISO") or p["shapeID"]
            aliases = [p["shapeName"], code]
            if p.get("shapeISO"):
                aliases.append(code.split("-", 1)[-1])
            features.append(
                dict(
                    type="Feature",
                    properties=dict(code=code, name=p["shapeName"], aliases=aliases),
                    geometry=feature["geometry"],
                )
            )
    from shapely.geometry import shape, mapping

    for f in features:
        geometry = shape(f["geometry"]).simplify(0.025, preserve_topology=True)
        f["geometry"] = dict(mapping(geometry))
        f["geometry"]["coordinates"] = coordinates(
            json.loads(json.dumps(f["geometry"]["coordinates"]))
        )
    result = dict(type="FeatureCollection", features=features)
    digest = write(OUT / f"{iso}.json", result)
    print(iso, len(features), flush=True)
    return iso, dict(
        file=f"{iso}.json",
        units=len(features),
        sha256=digest,
        source_url=metadata["simplifiedGeometryGeoJSON"],
        source_year=metadata.get("boundaryYear"),
        license=metadata["boundaryLicense"],
        license_url=metadata.get("licenseSource"),
        note="Simplified source polygons dissolved into 34 statistical regions under the 2025 reorganization; not survey boundaries."
        if iso == "VNM"
        else "Simplified source ADM1 polygons.",
        reorganization_source=VN_SOURCE if iso == "VNM" else None,
    )


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    CACHE.mkdir(parents=True, exist_ok=True)
    world_url = "https://raw.githubusercontent.com/nvkelso/natural-earth-vector/master/geojson/ne_110m_admin_0_countries.geojson"
    raw = fetch(world_url)
    world = dict(
        type="FeatureCollection",
        features=[
            dict(
                type="Feature",
                properties=dict(code=f["properties"]["ADM0_A3"], name=f["properties"]["NAME_EN"]),
                geometry=dict(
                    type=f["geometry"]["type"],
                    coordinates=coordinates(f["geometry"]["coordinates"]),
                ),
            )
            for f in raw["features"]
        ],
    )
    digest = write(OUT / "world.json", world)
    manifest = dict(
        retrieved_at=datetime.now(timezone.utc).isoformat(),
        world=dict(
            file="world.json",
            source_url=world_url,
            license="Natural Earth public domain",
            license_url="https://www.naturalearthdata.com/about/terms-of-use/",
            sha256=digest,
        ),
        adm1={},
    )
    with ThreadPoolExecutor(max_workers=4) as pool:
        for iso, metadata in pool.map(
            region, ["VNM", "USA", "IND", "GBR", "AUS", "CAN", "ZWE", "IRL", "UKR", "EGY"]
        ):
            manifest["adm1"][iso] = metadata
    write(OUT / "manifest.json", manifest)


if __name__ == "__main__":
    main()
