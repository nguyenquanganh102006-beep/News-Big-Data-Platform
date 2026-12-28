"""Tiny in-memory oracle checks without a running MongoDB."""
from unittest import TestCase
from unittest.mock import MagicMock

from phase7.profile_oracle import compare, extract


def fixture(token="a", **changes):
    db = MagicMock()
    db.head.find_one.return_value = {"revision": 1}
    doc = dict(_id="a", revision=1, late_arrival=False, body_fetch_status="ok",
               bronze_reference="bronze/date/" + token * 64 + ".manifest.json#2",
               evidence_json='{"country":"VN"}', updated_at=token)
    doc.update(changes)
    db.revisions.find.return_value.sort.return_value = [
        dict(_id=1, operation_id=token, source="stream", upserts={"catalog": [doc]},
             deletes={}, committed_at=token)]
    db.__getitem__.side_effect = lambda name: collection(doc if name == "catalog" else None)
    return db


def collection(doc):
    result = MagicMock()
    result.find.return_value.sort.return_value = [doc] if doc else []
    return result


class OracleTests(TestCase):
    def test_physical_shards_only(self):
        result = compare(extract(fixture()), extract(fixture("b")))
        self.assertTrue(result["passed"])
        self.assertIn("outbox.physical.operation_id", result["physical"])
        self.assertIn("collections.physical.catalog.bronze_reference", result["physical"])

    def test_evidence_late_provenance_body_all_matter(self):
        before = extract(fixture())
        after = extract(fixture(evidence_json=None, late_arrival=True,
                                body_fetch_status="cached", bronze_reference="other#3"))
        differences = compare(before, after)["differences"]
        for field in ("late.catalog.late_arrival", "body_fetch.catalog.body_fetch_status",
                      "provenance.catalog.bronze_reference", "business.catalog.evidence_json"):
            for group in ("collections", "outbox"):
                self.assertIn(group + "." + field, differences)

    def test_reject_moving_head_and_lost_data(self):
        db = fixture()
        db.head.find_one.side_effect = [{"revision": 1}, {"revision": 2}]
        with self.assertRaisesRegex(ValueError, "Unstable head"):
            extract(db)
        db = fixture()
        db.__getitem__.side_effect = lambda name: collection(None)
        with self.assertRaisesRegex(ValueError, "Missing catalog"):
            extract(db)
