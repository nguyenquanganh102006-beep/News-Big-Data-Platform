from unittest import TestCase
from scripts.simulation.sim_review import plan, target_reviews


class SimulationReviewTests(TestCase):
    def test_population_and_idempotence(self):
        self.assertEqual(target_reviews(94041), 54121)
        self.assertEqual(
            plan({"b": "B", "a": "A", "c": "C"}, {"A": 1, "B": 1, "C": 1}, {"d"}), ["a"]
        )
        self.assertEqual(plan({"b": "B", "c": "C"}, {"B": 1, "C": 1}, {"a", "d"}), [])

    def test_keeps_shared_events_and_rejects_inconsistent_data(self):
        self.assertEqual(plan({"a": "A", "b": "A", "c": "C"}, {"A": 2, "C": 1}, {"d"}), ["c"])
        with self.assertRaises(ValueError):
            plan({"a": "A"}, {"A": 2}, set())
