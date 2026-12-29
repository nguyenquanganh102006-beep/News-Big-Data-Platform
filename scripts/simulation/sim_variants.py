"""Deterministic fictional road incidents. For the isolated simulation only."""

from datetime import datetime, timedelta, timezone
from hashlib import sha256
from urllib.parse import urlsplit

from news_platform.config.article_sources import source_language
from news_platform.streaming.relay import normalized_bronze


START = datetime(2025, 1, 1, tzinfo=timezone.utc)
DAYS = (datetime(2026, 12, 29, tzinfo=timezone.utc) - START).days
PROVINCES = (
    "Đồng Nai",
    "Hà Nội",
    "Đà Nẵng",
    "Hải Phòng",
    "Nghệ An",
    "Lâm Đồng",
    "Quảng Ninh",
    "Đắk Lắk",
    "Quảng Ngãi",
    "Phú Thọ",
    "Cà Mau",
    "Khánh Hòa",
    "An Giang",
    "Cần Thơ",
    "Gia Lai",
    "Hà Tĩnh",
    "Sơn La",
    "Điện Biên",
    "Thanh Hóa",
    "Bắc Ninh",
    "Lào Cai",
    "Đồng Tháp",
    "Tây Ninh",
    "Hưng Yên",
)
PLACES = (
    "Sacramento, California",
    "Dallas, Texas",
    "Columbus, Ohio",
    "Miami, Florida",
    "Seattle, Washington",
    "Atlanta, Georgia",
    "Denver, Colorado",
    "Boston, Massachusetts",
    "Detroit, Michigan",
    "Phoenix, Arizona",
    "Portland, Oregon",
    "Chicago, Illinois",
    "Las Vegas, Nevada",
    "Baltimore, Maryland",
    "Nashville, Tennessee",
    "Boise, Idaho",
    "Melbourne, Victoria",
    "Brisbane, Queensland",
    "Sydney, New South Wales",
    "Toronto, Ontario",
    "Vancouver, British Columbia",
    "Calgary, Alberta",
)
PAIRS = (
    ("Xe tải", "xe khách", "truck", "bus"),
    ("Ô tô", "xe máy", "car", "motorcycle"),
    ("Xe buýt", "ô tô", "bus", "car"),
    ("Xe tải", "ô tô", "truck", "car"),
    ("Xe khách", "xe máy", "bus", "motorcycle"),
    ("Xe tải", "xe máy", "truck", "motorcycle"),
)
MONTHS = (
    "January February March April May June July August September October November December".split()
)


def variants(row):
    """Generate independent Bronze rows. Never copy a real person's name or URL."""
    if (
        row.get("simulation_parent_key")
        or urlsplit(row.get("link") or "").hostname == "simulation.invalid"
    ):
        raise ValueError("Expected an original article")
    parent = row.get("article_key") or normalized_bronze(row)["article_key"]
    source = row["source"]
    language = source_language(source)
    seed = sha256(parent.encode()).digest()
    places = PROVINCES if language == "vi" else PLACES
    for index in range(9):
        n = index + 1
        key = sha256(seed + bytes([n])).digest()
        # One report in each of nine non-overlapping time bands per original.
        first = index * DAYS // 9
        length = n * DAYS // 9 - first
        day = first + int.from_bytes(key[:2], "big") % length
        scene = START + timedelta(days=day, hours=key[2] % 13 + 1, minutes=key[3] % 60)
        stamp = (scene + timedelta(minutes=30 + key[4] % 90)).isoformat()
        locality = (seed[0] + index) % len(places)
        place = places[locality]
        road = 10 + (int.from_bytes(seed[5:7], "big") + index * 97) % 890
        left, right, a, b = PAIRS[key[7] % len(PAIRS)]
        deaths = int(key[8] < 60) + int(key[8] < 7)
        injuries = 1 + key[9] % (5 if "bus" in (a, b) else 2)
        if language == "vi":
            title = (
                f"{place}: {left} va chạm {right} trên quốc lộ {road}, "
                f"{deaths} người tử vong, {injuries} người bị thương"
            )
            description = f"Vụ tai nạn xảy ra lúc {scene:%H} giờ {scene:%M} phút ngày {scene:%d/%m/%Y} tại {place}."
            content = f"{left} và {right} va chạm trên quốc lộ {road}. Lực lượng cứu hộ đã đến hiện trường."
        else:
            title = f"{deaths} killed, {injuries} injured in {a} and {b} crash on Highway {road} in {place}"
            country = (
                "United States" if locality < 16 else "Australia" if locality < 19 else "Canada"
            )
            description = (
                f"The collision occurred at {scene:%H:%M} on "
                f"{MONTHS[scene.month - 1]} {scene.day}, {scene.year} in {place}, {country}."
            )
            content = f"A {a} collided with a {b} on Highway {road}. Emergency crews responded to the scene."
        yield normalized_bronze(
            {
                "source": source,
                "pub_date": stamp,
                "system_created_at": stamp,
                "crawled_at": stamp,
                "link": f"https://simulation.invalid/phase7-v1/{parent}/{n:02d}",
                "simulation_parent_key": parent,
                "simulation_variant": n,
                "title": title,
                "description": description,
                "content": content,
            }
        )
