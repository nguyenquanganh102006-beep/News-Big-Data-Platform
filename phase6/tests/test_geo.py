import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from xml.etree import ElementTree

import polars as pl

from phase6.geo import area_stats, centers, coordinate_audit, draw, locality, run


class GeoTest(unittest.TestCase):
    def test_hierarchy_and_casualties(self):
        row = dict(city="London", region="Ontario")
        x = locality(row, "CAN", {})
        y = locality(row, "GBR", {})
        self.assertEqual(["adm1", "city"], [l[0] for l in x])
        grouped = area_stats([("CAN", *x[1], 3, None), ("CAN", *x[1], 0, -1), ("GBR", *y[1], None, 2)])
        self.assertEqual(2, len(grouped))
        self.assertEqual(2, grouped[0]["events"])
        self.assertEqual(3, grouped[0]["deaths"])
        self.assertEqual(1, grouped[0]["deaths_coverage"])
        self.assertIsNone(grouped[0]["injuries"])
        self.assertIsNone(grouped[1]["deaths"])
        self.assertEqual(2, grouped[1]["injuries"])

    def test_alias_ambiguity(self):
        regions = {("VNM", "ha giang"): {("VNM-tuyenquang", "Tuyên Quang")}}
        row = {"province": "Tỉnh Hà Giang", "district": "A", "ward": "B"}
        self.assertEqual("VNM-tuyenquang", locality(row, "VNM", regions)[0][2])
        self.assertEqual([], locality(row, "Unknown", regions))
        row.update(region="Hà Nội")
        self.assertIsNone(locality(row, "VNM", regions)[0][2])

    def test_duplicate_ids(self):
        with self.assertRaises(ValueError):
            run(pl.DataFrame({"event_id": ["a", "a"]}), None, None)

    def test_coordinates_require_new_provenance_review(self):
        e = pl.DataFrame({"aggregation_evidence": ['{"city":"Hà Nội"}']})
        self.assertEqual(0, coordinate_audit(e, None)["verified_scene_points"])
        with self.assertRaises(ValueError):
            coordinate_audit(e, pl.DataFrame({"extraction_payload": ['{"lat":1,"lon":2}']}))

    @patch("phase6.geo.geonamescache.GeonamesCache")
    def test_ambiguous_names_not_mapped(self, cache):
        cache.return_value.get_countries.return_value = {"VN": {"iso3": "VNM"}}
        city = dict(name="Hà Nội", geonameid=1, countrycode="VN", admin1code="01", latitude=1, longitude=1)
        cache.return_value.get_cities.return_value = {"a": city, "b": dict(city, geonameid=2, admin1code="02")}
        row = dict(iso="VNM", city="HA NOI", province=None, region=None)
        self.assertEqual([], centers([row]))
        resolved = centers([dict(row, province="Hà Nội")])
        self.assertEqual(1, resolved[0]["city_id"])

    def test_svg(self):
        f = dict(properties={"name": "A & B", "code": "A"},
                 geometry={"type": "Polygon", "coordinates": [[[0, 0], [1, 0], [1, 1], [0, 0]]]})
        with TemporaryDirectory() as temp:
            path = Path(temp) / "world.svg"
            draw(path, [f], {"A": 3}, "World")
            self.assertEqual("A & B · 3", ElementTree.parse(path).find(".//{*}title").text)
