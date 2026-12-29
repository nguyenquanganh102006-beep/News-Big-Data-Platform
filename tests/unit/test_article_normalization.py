from copy import deepcopy
import unittest
import unicodedata
from news_platform.preprocessing.article_normalization import (
    clean_text,
    configured_language,
    normalize_text_fields,
)


class ArticleNormalizationTests(unittest.TestCase):
    def test_html_noise_removed_and_paragraphs_preserved(self):
        result = clean_text(
            '<p>First <a href="/">paragraph</a>.</p><script>evil()</script><nav>menu</nav><p>Second&nbsp;paragraph.</p>',
            paragraphs=True,
        )
        self.assertIn("\n", result)
        self.assertNotIn("evil", result)
        self.assertNotIn("menu", result)
        self.assertIn("Second paragraph.", result)

    def test_accents_numbers_and_comparisons_preserved(self):
        text = unicodedata.normalize("NFD", "Đồng Nai: 2 người bị thương; 3 < 5, 29A-123.45")
        self.assertEqual(clean_text(text), "Đồng Nai: 2 người bị thương; 3 < 5, 29A-123.45")

    def test_language_comes_from_config_even_for_short_title(self):
        r = normalize_text_fields({"title": "Crash in London", "language": "vi"}, language="en")
        self.assertEqual(r["language"], "en")
        self.assertEqual(r["content"], "")

    def test_input_not_mutated_and_identity_unchanged(self):
        row = {
            "title": "<b>News</b>",
            "url": "https://example.org/a?id=1",
            "article_key": "existing",
            "language": "en",
        }
        before = deepcopy(row)
        r = normalize_text_fields(row, language="vi")
        self.assertEqual(row, before)
        self.assertEqual(r["article_key"], "existing")
        self.assertEqual(r["url"], row["url"])
        self.assertEqual(r["language"], "vi")

    def test_missing_language_configuration_is_not_guessed(self):
        with self.assertRaises(ValueError):
            configured_language(None)
        with self.assertRaises(ValueError):
            configured_language("english")

    def test_invalid_text_is_not_silently_stringified(self):
        with self.assertRaises(TypeError):
            normalize_text_fields({"title": {"bad": "payload"}}, language="en")

    def test_idempotent(self):
        r = normalize_text_fields(
            {"title": " Tin\u200b mới ", "description": "<p>Lead</p>", "content": "<p>Body</p>"},
            language="vi",
        )
        self.assertEqual(normalize_text_fields(r, language="vi"), r)


if __name__ == "__main__":
    unittest.main()
