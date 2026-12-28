"""Phase 6 offline geography. No geocoding services or UI dependencies."""
from collections import Counter, defaultdict
from html import escape
import json
from math import sqrt
from pathlib import Path
import re
import unicodedata

import geonamescache
import polars as pl

CONFIG = Path(__file__).resolve().parents[1] / "src/config"
MAPS = CONFIG / "map_boundaries"
UNKNOWN = "Unknown"


def key(value):
    text = unicodedata.normalize("NFKD", value or "").casefold().replace("đ", "d")
    return " ".join("".join(c for c in text if not unicodedata.combining(c)).split())


def admin_key(value):
    name = re.sub(r"^(tinh|thanh pho|tp\.?|state of|province of) ", "", key(value))
    return re.sub(" province$", "", name)


def admin_lookup(iso, name):
    # GeoNames spells some Vietnamese municipalities without spaces.
    return name.replace(" ", "") if iso == "VNM" else name


def read(path):
    return json.loads(path.read_text(encoding="utf8"))


def boundaries(code):
    return read(MAPS / f"{code}.json")["features"]


def boundary_index():
    # Retain names only. Load one country's polygons at a time.
    regions = defaultdict(set)
    for iso in sorted(read(MAPS / "manifest.json")["adm1"]):
        for feature in boundaries(iso):
            p = feature["properties"]
            for alias in [p["name"], *p["aliases"]]:
                if admin_key(alias):
                    regions[iso, admin_key(alias)].add((p["code"], p["name"]))
    return regions


def locality(row, iso, regions):
    """Build levels separately. Never add counts across levels."""
    parents = {admin_key(row.get(f)) for f in ("province", "region")} - {""}
    hits = [regions.get((iso, p), set()) for p in sorted(parents)]
    match = set.intersection(*hits) if hits else set()
    code, region = next(iter(match)) if len(match) == 1 else (None, None)
    region = region or (" / ".join(sorted(parents)) or None)
    city, district, ward = (key(row.get(k)) or None for k in ("city", "district", "ward"))
    levels = []
    if iso != UNKNOWN:
        if region:
            levels.append(("adm1", region, code, None, None, None))
        if city:
            levels.append(("city", region, code, city, None, None))
        if district and region:
            levels.append(("district", region, code, city, district, None))
            if ward:
                levels.append(("ward", region, code, city, district, ward))
    return levels


def centers(rows):
    """Accept only unambiguous city names within country and available ADM1."""
    wanted = {(r["iso"], key(r["city"])) for r in rows if key(r["city"])}
    if not wanted:
        return []
    gc = geonamescache.GeonamesCache(min_city_population=15000)
    countries = {k: v["iso3"] for k, v in gc.get_countries().items()}
    admins = defaultdict(set)
    for code, name, ascii_name, _ in read(CONFIG / "geonames_admin1.json")["rows"]:
        cc, admin = code.split(".", 1)
        for alias in (name, ascii_name, admin):
            iso = countries.get(cc)
            admins[iso, admin_lookup(iso, admin_key(alias))].add(admin)

    candidates = defaultdict(dict)
    for city in gc.get_cities().values():
        iso = countries.get(city["countrycode"])
        for name in [city["name"], *city.get("alternatenames", [])]:
            pair = iso, key(name)
            if pair in wanted:
                candidates[pair][city["geonameid"]] = city
    counts = Counter()
    for row in rows:
        iso = row["iso"]
        places = list(candidates.get((iso, key(row["city"])), {}).values())
        for field in ("region", "province"):
            region = admin_key(row[field])
            if region:
                allowed = admins[iso, admin_lookup(iso, region)]
                places = [c for c in places if c["admin1code"] in allowed]
        if len(places) == 1:
            c = places[0]
            counts[iso, c["geonameid"], c["name"], c["latitude"], c["longitude"]] += 1
    return [dict(iso=k[0], city_id=k[1], city=k[2], center_lat=k[3], center_lon=k[4], events=n)
            for k, n in sorted(counts.items(), key=lambda item: (-item[1], item[0]))]


def draw(path, features, counts, title, bubbles=None):
    """Equirectangular statistics only. The map is not a survey product."""
    def rings(shape):
        polygons = shape["coordinates"]
        if shape["type"] == "Polygon":
            polygons = [polygons]
        return [ring for poly in polygons for ring in poly]

    coords = [p for f in features for ring in rings(f["geometry"]) for p in ring]
    xs, ys = zip(*coords)
    x0, x1, y0, y1 = min(xs), max(xs), min(ys), max(ys)
    scale = min(960 / (x1 - x0), 450 / (y1 - y0))
    left = (1000 - scale * (x1 - x0)) / 2
    def point(x, y):
        return left + scale * (x - x0), 54 + scale * (y1 - y)
    svg = ['<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1000 570" font-family="sans-serif">',
           '<rect width="100%" height="100%" fill="#fafcff"/>',
           f'<text x="18" y="28" font-size="20">{escape(title)}</text>']
    colors = ["#d9e2ec", "#fecaca", "#fb923c", "#ef4444", "#ac1426", "#620923"]
    for f in features:
        p = f["properties"]
        n = counts.get(p["code"], 0)
        color = colors[sum(n >= threshold for threshold in (1, 5, 20, 50, 200))]
        d = "".join("M" + " ".join("%.1f,%.1f" % point(*coord) for coord in ring) + "Z"
                    for ring in rings(f["geometry"]))
        label = escape(p["name"]) + (f" · {n}" if bubbles is None else "")
        svg.append(f'<path d="{d}" fill="{color}" fill-rule="evenodd" stroke="white" '
                   f'stroke-width=".45"><title>{label}</title></path>')
    if bubbles is None:
        for i, label in enumerate(["Chưa ghi nhận", "1–4", "5–19", "20–49", "50–199", "≥200"]):
            x = 20 + i * 165
            svg.append(f'<rect x="{x}" y="518" width="20" height="15" fill="{colors[i]}"/>'
                       f'<text x="{x+25}" y="531" font-size="14">{label}</text>')
        credit = "Natural Earth" if "world" in path.name else "geoBoundaries gbOpen VNM 2008 · gộp 34 đơn vị"
    else:
        for row in bubbles:
            x, y = point(row["center_lon"], row["center_lat"])
            n = row["events"]
            svg.append(f'<circle cx="{x:.2f}" cy="{y:.2f}" r="{2*sqrt(n):.2f}" fill="#af1039" '
                       f'opacity=".68"><title>{escape(row["city"])} ({row["iso"]}) · {n}</title></circle>')
        credit = "Natural Earth · GeoNames CC BY 4.0 · Diện tích hình tròn tỷ lệ với số vụ"
    svg.append(f'<text x="18" y="555" font-size="13">{credit} · Chỉ dùng thống kê báo chí</text></svg>')
    path.write_text("\n".join(svg) + "\n", encoding="utf8")


def area_stats(levels):
    keys = ["iso", "level", "region", "adm1_code", "city", "district", "ward"]
    if not levels:
        return []
    df = pl.DataFrame(levels, schema=[*keys, "deaths", "injuries"], orient="row", infer_schema_length=None)
    metrics = []
    for field in ("deaths", "injuries"):
        c = pl.col(field).cast(pl.Int64)
        valid = c.filter(c >= 0)
        metrics.extend([pl.when(valid.len() > 0).then(valid.sum()).alias(field),
                        valid.len().alias(field + "_known"), (valid.len()/pl.len()).alias(field + "_coverage")])
    return df.group_by(keys).agg(pl.len().alias("events"), *metrics).sort(keys).to_dicts()


def coordinate_audit(events, articles):
    """Count raw coordinate candidates. Require a new audit if the schema evolves."""
    audit = {"events": events.height}
    for table, frame, field in (("event", events, "aggregation_evidence"),
                                ("article", articles, "extraction_payload")):
        if frame is None:
            continue
        coord = {"latitude", "longitude", "lat", "lon", "lng", "coordinates"}
        audit[table + "_coord_columns"] = len(coord.intersection(frame.columns))
        hits = 0
        if field in frame.columns:
            hits = frame[field].str.contains(r'(?i)"(?:latitude|longitude|lat|lon|lng|coordinates)"\s*:').sum()
        audit[table + "_payload_candidates"] = hits
        if hits or audit[table + "_coord_columns"]:
            raise ValueError("New coordinate fields detected. Validate precision and provenance before C7.")
    return dict(audit, verified_scene_points=0)


def run(events, articles, links, figures=None):
    if events["event_id"].n_unique() != events.height or events["event_id"].null_count():
        raise ValueError("Expected one row per canonical event")
    fields = "event_id, country, country_method, province, region, city, district, ward"
    rows = events.select(*fields.split(", "), "total_fatalities", "total_injuries").to_dicts()
    countries = geonamescache.GeonamesCache().get_countries()
    codes = {key(alias): r["iso3"] for k, r in countries.items() for alias in (k, r["iso3"], r["name"])}
    codes.update({"viet nam": "VNM", "usa": "USA", "uk": "GBR"})
    names = {r["iso3"]: r["name"] for r in countries.values()}
    regions = boundary_index()
    origins = defaultdict(Counter)
    adm1 = Counter()
    levels, located, casualty = [], 0, 0
    for row in rows:
        iso = codes.get(key(row["country"]), key(row["country"]) or UNKNOWN)
        row["iso"] = iso
        origin = {"publisher_default": "publisher", "text_context": "text",
                  "gazetteer_context": "inferred", "article_dateline": "dateline"}.get(
                      row["country_method"], "unclassified")
        origins[iso][origin if iso != UNKNOWN else "unclassified"] += 1
        geography = locality(row, iso, regions)
        d, i = row["total_fatalities"], row["total_injuries"]
        if geography:
            located += 1
            casualty += int(any(v is not None and v >= 0 for v in (d, i)))
        for grouping in geography:
            levels.append((iso, *grouping, d, i))
            if grouping[0] == "adm1" and grouping[2]:
                adm1[iso, grouping[2]] += 1

    total = len(rows)
    counts = Counter({k: sum(v.values()) for k, v in origins.items()})
    country_rows = [
        dict(iso=iso, country=names.get(iso, iso), events=counts[iso],
             **{k: origins[iso][k] for k in ("text", "inferred", "dateline", "publisher", "unclassified")})
        for iso in sorted(set(counts) | {UNKNOWN}, key=lambda k: (-counts[k], k))]
    top = next((r for r in country_rows if r["iso"] != UNKNOWN), None)
    assumed = sum(r["publisher"] for r in country_rows)
    world = boundaries("world")
    world_codes = {f["properties"]["code"] for f in world}
    mapped = sum(n for code, n in counts.items() if code in world_codes)
    region_total = sum(adm1.values())
    stats = area_stats(levels)
    grouped = [{k: v for k, v in r.items() if not k.startswith(("deaths", "injuries"))} for r in stats]
    city_rows = centers(rows)
    city_total = sum(r["events"] for r in city_rows)
    if figures:
        figures.mkdir(parents=True, exist_ok=True)
        draw(figures / "C4_world.svg", world, counts, f"Quốc gia · {mapped}/{total} vụ có ranh giới")
        vn = {code: n for (iso, code), n in adm1.items() if iso == "VNM"}
        draw(figures / "C4_VNM.svg", boundaries("VNM"), vn,
             f"Việt Nam · {sum(vn.values())}/{counts['VNM']} vụ ghép được tỉnh/thành")
        draw(figures / "C5_cities.svg", world, {}, f"Tâm thành phố · {city_total}/{total} vụ · Không phải hiện trường", city_rows)

    maps = [dict(level="country", iso=k, code=k, events=n, mapped=n if k in world_codes else 0,
                 unmapped=0 if k in world_codes else n) for k, n in sorted(counts.items())]
    by_iso = Counter()
    for (iso, code), n in sorted(adm1.items()):
        by_iso[iso] += n
        maps.append(dict(level="adm1", iso=iso, code=code, events=n, mapped=n, unmapped=0))
    for k, n in sorted(counts.items()):
        if n > by_iso[k]:
            maps.append(dict(level="adm1", iso=k, code=None, events=n-by_iso[k], mapped=0, unmapped=n-by_iso[k]))

    def feature(name, question, required, operations, rules, result, eligible, insight, limits, improve, status="PARTIAL"):
        return dict(name=name, question=question, source="Gold canonical_dashboard_events + aggregation_evidence",
                    fields=required, rules=rules, insight=insight, limits=limits, improve=improve,
                    status=status, total=total, eligible=eligible, rows=result, operations=operations)

    source_limit = f"Có {assumed} vụ gán nước theo nguồn báo. Mức đưa tin khác nhau giữa các nước."
    keys = ("Khóa gồm nước, cấp, cha và tên chuẩn Unicode. ADM1 ghép bí danh duy nhất, tên chưa khớp "
            "giữ dạng chuẩn văn bản. Quận cần tỉnh, phường cần quận. Không cộng chéo các cấp.")
    return {
        "C1": feature(
            "Số vụ theo quốc gia", "Nước nào xuất hiện nhiều và dựa trên bằng chứng nào?",
            "event_id, country, country_method", "Group by ISO3 and selected country method, count distinct events, sort descending",
            "text là ngữ cảnh bài, inferred là tra địa danh, dateline là dòng địa danh, publisher là giả định. "
            "Không rõ căn cứ vào unclassified. Unknown dành cho thiếu tên nước.", country_rows,
            total-counts[UNKNOWN], (f"{top['country']} đứng đầu với {top['events']} vụ, gồm {top['publisher']} "
            "vụ suy theo nguồn. Cần giữ bộ lọc căn cứ khi đối chiếu các nước." if top else "Không có quốc gia xác định."),
            source_limit, "Kiểm tra mẫu bài có country_method=publisher_default."),
        "C2": feature(
            "Số vụ theo địa phương", "Có thể chia nhỏ số vụ tới cấp hành chính nào?", fields,
            "Group by country and administrative hierarchy separately per level, count distinct event_id",
            keys, grouped, located, f"{located} vụ có địa phương. Chỉ {sum(r['events'] for r in stats if r['level']=='ward')} "
            "vụ đủ khóa phường, nên xem cả cấp rộng hơn.", source_limit + " Thiếu tên cha có thể làm trùng tên thành phố.",
            "Lưu mã hành chính theo phiên bản và khóa cha."),
        "C3": feature(
            "Thương vong theo địa phương", "Nơi nào có số liệu tử vong hoặc bị thương?", fields+", total_fatalities, total_injuries",
            "Group by locality and level, sum valid measures independently with non-null coverage",
            keys+" Chỉ cộng số không âm, NULL khi toàn bộ thiếu.", stats, casualty,
            f"{located-casualty}/{located} vụ có địa phương nhưng thiếu cả hai chỉ số. Tổng địa phương chỉ phản ánh phần đã biết.",
            "Chưa có mẫu số lưu lượng để xếp hạng an toàn. "+source_limit, "Ưu tiên đối soát nơi coverage thấp."),
        "C4": feature(
            "Bản đồ hành chính", "Bao nhiêu vụ gắn được vào biên giới nước và tỉnh/bang?", fields,
            "Join country and unambiguous ADM1 aliases to bundled polygons, count per shape and unmapped",
            "Coverage chính tính theo quốc gia. Mỗi cấp có mẫu số riêng, tỉnh Việt Nam quy đổi 34 đơn vị trên bản đồ.",
            maps, mapped, f"Có {total-mapped} vụ ngoài bản đồ quốc gia. Cấp tỉnh/bang chỉ ghép {region_total}/{total} vụ, "
            f"thiếu {total-region_total} vụ nên màu trống chưa chứng minh an toàn.",
            "Natural Earth và geoBoundaries trong src/config/map_boundaries/manifest.json chỉ có ADM1 cho 10 nước. "+source_limit,
            "Bổ sung địa giới có phiên bản cho các nước còn thiếu."),
        "C5": feature(
            "Bản đồ thành phố", "Bao nhiêu vụ ghép được tâm thành phố?", "event_id, country, city, region, province",
            "Join city aliases within country and supplied ADM1, keep unique matches, group by GeoNames ID",
            "GeoNames cities15000 ngoại tuyến, chỉ xét tên thành phố có sẵn. Diện tích điểm tỷ lệ số vụ.", city_rows, city_total,
            f"{city_total} vụ gắn được vào {len(city_rows)} tâm thành phố. {total-city_total} vụ ngoài bản đồ khiến thị trấn nhỏ dễ bị thiếu.",
            "Tâm tổng hợp không chỉ hiện trường. Tên duy nhất trong từ điển có thể trùng ngoài từ điển. "+source_limit,
            "Thêm mã thành phố đã xác thực và từ điển thị trấn nhỏ."),
        "C7": feature(
            "Điểm nóng hiện trường", "Có đủ vị trí chính xác để tổng hợp ô không gian?", "event_id, latitude, longitude, location_precision, confidence",
            "Conditional only: filter verified scene points, group by spatial grid and count distinct event_id",
            "Chỉ chấp nhận tọa độ hiện trường hợp lệ, có bằng chứng và độ chính xác. Cấm dùng tâm địa danh.",
            [coordinate_audit(events, articles)], 0,
            f"Không có điểm hiện trường đã xác thực trong {total} vụ. Dùng {city_total} lượt ánh xạ C5 sẽ tạo cụm giả.",
            "Gold chưa có cặp tọa độ hiện trường kèm độ chính xác. Địa chỉ thiếu số nhà hoặc giao lộ khó định vị duy nhất.",
            "Thêm latitude, longitude, location_precision, confidence, provider, evidence, verified_at. "
            "Chuẩn hóa đường và giao lộ theo nước, kiểm tra ranh giới, duyệt thủ công ứng viên mơ hồ trước khi chia ô.",
            "BLOCKED"),
    }
