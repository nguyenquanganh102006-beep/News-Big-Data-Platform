import unittest
import polars as pl
from benchmark.roles.processor_check import compare


class RoleComparisonTests(unittest.TestCase):
    def test_all_differences_counted_even_after_example_limit(self):
        expected=pl.DataFrame({'article_key':[str(i) for i in range(250)],'fatalities':[None]*250})
        actual=expected.with_columns(pl.lit(0).alias('fatalities'))
        result=compare(expected,actual)
        self.assertFalse(result['passed'])
        self.assertEqual(result['different_rows'],250)
        self.assertEqual(len(result['differences']),100)

    def test_extra_rows_cannot_disappear_in_zip_comparison(self):
        expected=pl.DataFrame({'article_key':['a'],'country':['VN']})
        actual=pl.DataFrame({'article_key':['a','b'],'country':['VN','US']})
        result=compare(expected,actual)
        self.assertFalse(result['passed'])
        self.assertEqual(result['different_rows'],1)
        self.assertEqual(result['differences'][0]['article_key'],'b')

    def test_json_object_order_is_not_a_business_difference(self):
        expected=pl.DataFrame({'article_key':['a'],'evidence_json':['{"country":"VN","count":1}']})
        actual=pl.DataFrame({'article_key':['a'],'evidence_json':['{"count":1,"country":"VN"}']})
        self.assertTrue(compare(expected,actual)['passed'])
