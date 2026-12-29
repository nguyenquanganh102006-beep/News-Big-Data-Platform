"""Offline tests for synthetic Bronze identity, repeatability and matching inputs."""

from dataclasses import asdict
from datetime import datetime
import re
import unittest
from urllib.parse import urlsplit

from news_platform.config import MatchConfig
from news_platform.matching.adapter import prepare_article
from news_platform.matching.matching import decide_match
from news_platform.matching.similarity import TextModel
from news_platform.extraction import extract_accident
from news_platform.classification.classifier import classify_article
from news_platform.streaming.relay import normalized_bronze
from scripts.simulation.sim_variants import variants


class SimulationVariantsTests(unittest.TestCase):
    def test_determinism_and_provenance(self):
        original = dict(
            source="vnexpress",
            article_key="parent",
            title="private",
            content="private",
            link="https://example.org/article",
        )
        rows = list(variants(original))
        self.assertEqual(len(rows), 9)
        self.assertEqual(rows, list(variants(original)))
        self.assertEqual(len({r["article_key"] for r in rows}), 9)
        self.assertEqual(len({r["pub_date"][:10] for r in rows}), 9)
        self.assertEqual(
            len({r["article_key"] for r in rows + list(variants(dict(original, article_key="b")))}),
            18,
        )
        for n, row in enumerate(rows, 1):
            self.assertNotIn("private", str(row))
            self.assertEqual(row["simulation_parent_key"], "parent")
            self.assertEqual(row["simulation_variant"], n)
            self.assertEqual(row, normalized_bronze(row))
            self.assertEqual(urlsplit(row["link"]).hostname, "simulation.invalid")
            self.assertIn(datetime.fromisoformat(row["pub_date"]).year, (2025, 2026))
        with self.assertRaises(ValueError):
            list(variants(rows[0]))

    def test_bilingual_replay_through_rules(self):
        for source in ("vnexpress", "1011now.com"):
            roads, regions, deaths = set(), set(), set()
            for row in variants(dict(source=source, article_key="0")):
                text = row["title"], row["description"], row["content"]
                decision = classify_article(*text, language=row["language"], link=row["link"])
                self.assertEqual(decision.label, "accident")
                facts = extract_accident(
                    *text, language=row["language"], source=source, published_at=row["pub_date"]
                )
                self.assertEqual(facts.incident_date, row["pub_date"][:10])
                self.assertTrue(facts.country and facts.region and facts.road)
                roads.add(facts.road)
                regions.add(facts.region)
                deaths.add(facts.fatalities)
                expected = re.findall(r"(\d+) (?:người|killed|injured)", row["title"])
                self.assertEqual((facts.fatalities, facts.injuries), tuple(map(int, expected)))
                item = prepare_article({**row, **asdict(facts), "accident_label": decision.label})
                self.assertEqual(item["reasons"], [])
                model = TextModel([item["text"]], semantic_model=None)
                self.assertEqual(
                    decide_match(item, [], model, MatchConfig())["decision"], "new_event"
                )
            self.assertEqual(len(roads), 9)
            self.assertEqual(len(regions), 9)
            self.assertIn(0, deaths)


if __name__ == "__main__":
    unittest.main()
