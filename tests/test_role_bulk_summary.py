import unittest

from benchmark.roles.bulk_summary import summarize_values


class BulkSummaryTests(unittest.TestCase):
    def test_small_sample_is_reported_without_a_confidence_interval(self):
        result=summarize_values([10,20,30])
        self.assertEqual(result['median'],20)
        self.assertIsNone(result['median_bootstrap_95_interval'])
        self.assertEqual(result['values'],[10,20,30])

    def test_nonfinite_measurements_cannot_enter_summary(self):
        for values in ([float('nan')],[float('inf')],[-1],[]):
            with self.subTest(values=values):
                with self.assertRaises(AssertionError):summarize_values(values)


if __name__=='__main__':
    unittest.main()
