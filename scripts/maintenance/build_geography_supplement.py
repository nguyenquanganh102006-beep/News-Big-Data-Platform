"""Build versioned ambiguity/admin lookup from official GeoNames country dumps.

Country archives stay in data_artifacts; only supplemental homonyms and admin
records ship with the code. No article identities or publisher priors are used.
"""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import hashlib, json, zipfile, unicodedata
from pathlib import Path
import requests
import geonamescache

ROOT = Path(__file__).resolve().parents[2]
HOME = ROOT / "data_artifacts/geography_deep_review_20261201/geonames"
COUNTRIES = ("US", "GB", "CA", "AU", "IN", "IE", "NZ", "ZA")
URL = "https://download.geonames.org/export/dump/"


def norm(v):
    return " ".join(
        "".join(c for c in unicodedata.normalize("NFKD", v) if not unicodedata.combining(c))
        .casefold()
        .split()
    )


def download(code):
    path = HOME / (code + ".zip")
    if not path.is_file():
        response = requests.get(URL + code + ".zip", stream=True, timeout=(10, 60))
        response.raise_for_status()
        temp = path.with_suffix(".zip.tmp")
        with temp.open("wb") as output:
            for chunk in response.iter_content(1024 * 1024):
                output.write(chunk)
        with zipfile.ZipFile(temp) as archive:
            assert archive.testzip() is None
        temp.replace(path)
    print(f"[Geography source] {code} {path.stat().st_size} bytes", flush=True)
    return path


def main():
    HOME.mkdir(parents=True, exist_ok=True)
    gc = geonamescache.GeonamesCache(min_city_population=1000)
    keys = {norm(v["name"]) for v in gc.get_cities().values()}
    seen = set()
    records = []
    sources = []
    with ThreadPoolExecutor(max_workers=4) as pool:
        paths = list(pool.map(download, COUNTRIES))
    for code, path in zip(COUNTRIES, paths):
        sources.append(
            dict(url=URL + code + ".zip", sha256=hashlib.sha256(path.read_bytes()).hexdigest())
        )
        with zipfile.ZipFile(path) as archive, archive.open(code + ".txt") as rows:
            for line in rows:
                v = line.decode("utf-8").rstrip("\n").split("\t")
                if (
                    len(v) < 15
                    or v[6] != "P"
                    or v[7]
                    not in {
                        "PPL",
                        "PPLA",
                        "PPLA2",
                        "PPLA3",
                        "PPLA4",
                        "PPLC",
                        "PPLX",
                        "PPLL",
                        "PPLG",
                    }
                ):
                    continue
                for name in (v[1], v[2], *v[3].split(",")):
                    key = norm(name)
                    identity = (key, v[8], v[10])
                    # All primary neighborhood names supplement the population
                    # threshold; other aliases only add ambiguity candidates.
                    neighborhood = v[7] == "PPLX" and name in (v[1], v[2])
                    if (key not in keys and not neighborhood) or identity in seen:
                        continue
                    seen.add(identity)
                    records.append([key, int(v[0]), v[1], v[8], v[10]])
    admin_path = HOME / "admin2Codes.txt"
    if not admin_path.is_file():
        response = requests.get(URL + "admin2Codes.txt", timeout=60)
        response.raise_for_status()
        admin_path.write_bytes(response.content)
    admins = [
        line.split("\t")
        for line in admin_path.read_text(encoding="utf-8").splitlines()
        if len(line.split("\t")) == 4
    ]
    sources.append(
        dict(
            url=URL + "admin2Codes.txt", sha256=hashlib.sha256(admin_path.read_bytes()).hexdigest()
        )
    )
    result = dict(
        license="GeoNames, CC BY 4.0 https://creativecommons.org/licenses/by/4.0/",
        retrieved_at=datetime.now(timezone.utc).isoformat(),
        sources=sources,
        columns=["lookup_name", "geonameid", "name", "country_code", "admin1_code"],
        places=records,
        admin2=admins,
    )
    target = ROOT / "src/news_platform/config/geonames_supplement.json"
    target.write_text(
        json.dumps(result, ensure_ascii=False, separators=(",", ":")), encoding="utf-8"
    )
    print(
        json.dumps(
            dict(supplemental_places=len(records), admin2=len(admins), bytes=target.stat().st_size)
        ),
        flush=True,
    )


if __name__ == "__main__":
    main()
