from datetime import datetime,timezone
from pathlib import Path
import sys
import tempfile
import unittest

import duckdb

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'benchmark/roles'))
from neo4j_graph import CypherError,decode,wire,reported_place,graph_facts,import_graph
from query_pack import DDL


class GraphControlTests(unittest.TestCase):
    def test_http_success_body_with_cypher_error_is_failure(self):
        packet={'results':[],'errors':[{'code':'Neo.ClientError.Schema.ConstraintValidationFailed','message':'synthetic'}]}
        with self.assertRaises(CypherError):decode(packet,1)
        with self.assertRaises(ValueError):decode({'results':[]},1)
        with self.assertRaises(ValueError):decode({'results':[],'errors':[]},1)
        with self.assertRaises(ValueError):
            decode({'results':[{'columns':['x'],'data':[{'row':[]}]}],'errors':[]},1)

    def test_timestamp_precision_and_integer_range_are_explicit(self):
        self.assertEqual(wire(datetime(2026,12,2,10,0,0,123456,tzinfo=timezone.utc)),
                         '2026-12-02T10:00:00.123456+00:00')
        self.assertEqual(wire(2**62+1),2**62+1)
        self.assertIsNone(wire(None))
        with self.assertRaises(ValueError):wire(2**63)
        with self.assertRaises(ValueError):wire(datetime(2026,12,2))

    def test_unknown_geography_does_not_invent_shared_place(self):
        first=reported_place({'event_id':'a'});second=reported_place({'event_id':'b'})
        self.assertEqual(first['level'],'unknown')
        self.assertNotEqual(first['place_id'],second['place_id'])
        first=reported_place({'event_id':'a','country':'VN','city':'Hà Nội'})
        second=reported_place({'event_id':'b','country':'VN','city':'Hà Nội'})
        self.assertEqual(first['place_id'],second['place_id'])
        self.assertEqual(first['level'],'city')

    def test_input_links_and_titles_are_preserved_without_cypher_interpolation(self):
        title="English\u2029Tiếng Việt '; MATCH (n) RETURN n"
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'normalized.duckdb'
            with duckdb.connect(str(path)) as db:
                db.execute(DDL)
                db.execute("INSERT INTO events(event_id,country,city) VALUES ('a','VN','Hà Nội'),('b',NULL,NULL)")
                db.execute("INSERT INTO articles(article_key,source,title) VALUES ('article','source',?)",[title])
                db.execute("INSERT INTO event_articles VALUES ('article','a'),('article','a')")
            facts=graph_facts(path)
            self.assertEqual(len(facts['links']),2)
            self.assertEqual([row['ordinal'] for row in facts['links']],[0,1])
            self.assertEqual(facts['articles'][0]['title'],title)
            calls=[]
            class Client:
                def query(self,statement,parameters=None):
                    calls.append((statement,parameters))
                    return [[0]] if statement.startswith('MATCH (n:RoleBenchRun') else []
            import_graph(Client(),facts,'a'*32)
            self.assertTrue(any(row.get('title')==title for _,parameters in calls if parameters
                                for row in parameters.get('rows',[])))
            self.assertTrue(all(title not in statement for statement,_ in calls))
            with duckdb.connect(str(path)) as db:
                db.execute("INSERT INTO event_articles VALUES ('missing','a')")
            with self.assertRaisesRegex(ValueError,'Dangling'):graph_facts(path)
