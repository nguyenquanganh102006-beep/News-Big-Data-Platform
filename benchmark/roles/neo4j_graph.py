"""Private article/event/reported-geography graph, not an event-matching model.

Only normalized query facts are represented. Unknown geography is event-local;
equal reported locality strings are never evidence of the same real accident.
"""
import base64
from datetime import date,datetime,timezone
from decimal import Decimal
import hashlib
import json
import re
from urllib.request import Request,urlopen

import duckdb

from serving_snapshot import canonical

GEO=('country','region','city','province','district')
LABELS={'events':('RoleBenchEvent','event_id'),'articles':('RoleBenchArticle','article_key'),
        'places':('RoleBenchPlace','place_id')}


class CypherError(RuntimeError):
    def __init__(self,errors):
        self.errors=errors
        super().__init__('Neo4j statement errors: '+canonical(errors))


def decode(packet,statements):
    if not isinstance(packet.get('errors'),list):raise ValueError('Missing Neo4j error status')
    if packet['errors']:raise CypherError(packet['errors'])
    results=packet.get('results')
    if not isinstance(results,list) or len(results)!=statements:raise ValueError('Neo4j result count differs')
    output=[]
    for result in results:
        columns=result['columns'];rows=[]
        for item in result['data']:
            row=item['row']
            if len(row)!=len(columns):raise ValueError('Neo4j result row width differs')
            rows.append(row)
        output.append(rows)
    return output


class Client:
    def commit(self,statements):
        # Functional legacy HTTP control on pinned 5.26, not Bolt performance.
        body=json.dumps({'statements':statements},ensure_ascii=False).encode('utf-8')
        auth=base64.b64encode(b'neo4j:role_benchmark_local_only').decode('ascii')
        request=Request('http://serving-neo4j:7474/db/neo4j/tx/commit',data=body,method='POST',
            headers={'Authorization':'Basic '+auth,'Content-Type':'application/json','Accept':'application/json'})
        with urlopen(request,timeout=120) as response:packet=json.loads(response.read())
        return decode(packet,len(statements))

    def query(self,statement,parameters=None):
        return self.commit([{'statement':statement,'parameters':parameters or {}}])[0]


def wire(value):
    if value is None or isinstance(value,(str,bool)):return value
    if isinstance(value,Decimal):
        if not value.is_finite() or value!=value.to_integral_value():raise ValueError('Unexpected fractional graph fact')
        value=int(value)
    if isinstance(value,int):
        if not -(2**63)<=value<2**63:raise ValueError('Neo4j integer property exceeds signed 64-bit range')
        return value
    if isinstance(value,datetime):
        if value.tzinfo is None:raise ValueError('Expected UTC-aware normalized graph timestamp')
        return value.astimezone(timezone.utc).isoformat(timespec='microseconds')
    if isinstance(value,date):return value.isoformat()
    raise TypeError('Unexpected normalized graph value: '+type(value).__name__)


def private_run(run):
    if not re.fullmatch(r'[0-9a-f]{32}',run):raise ValueError('Invalid private graph run')


def reported_place(event):
    geography={name:event.get(name) for name in GEO}
    known=lambda value:isinstance(value,str) and bool(value.strip())
    if known(geography['district']):level='district'
    elif known(geography['city']):level='city'
    elif known(geography['province']) or known(geography['region']):level='administrative'
    elif known(geography['country']):level='country'
    else:level='unknown'
    identity={'geography':geography,'unknown_event':event['event_id'] if level=='unknown' else None}
    return dict(geography,level=level,place_id=hashlib.sha256(canonical(identity).encode('utf-8')).hexdigest())


def graph_facts(database):
    with duckdb.connect(str(database),read_only=True) as db:
        db.execute("SET TimeZone='UTC'")
        def table(name):
            columns=[item[0] for item in db.execute('DESCRIBE '+name).fetchall()]
            return [{name:wire(value) for name,value in zip(columns,row)} for row in db.execute('SELECT * FROM '+name).fetchall()]
        events=table('events');articles=table('articles');links=table('event_articles')
    event_ids={row['event_id'] for row in events};article_ids={row['article_key'] for row in articles}
    if len(event_ids)!=len(events) or len(article_ids)!=len(articles):raise ValueError('Duplicate graph node identifiers')
    if None in event_ids or None in article_ids:raise ValueError('Missing graph node identifier')
    for ordinal,link in enumerate(links):
        if link['event_id'] not in event_ids or link['article_key'] not in article_ids:raise ValueError('Dangling source graph link')
        link['ordinal']=ordinal
    places={};nodes=[]
    for event in events:
        place=reported_place(event);places[place['place_id']]=place
        nodes.append({key:event[key] for key in ('event_id','first_published_at','total_fatalities','total_injuries')}
                     | {'place_id':place['place_id']})
    return {'events':nodes,'articles':articles,'places':list(places.values()),'links':links}


def import_graph(client,facts,run):
    private_run(run)
    if client.query('MATCH (n:RoleBenchRun {run_id:$run}) RETURN count(n)',{'run':run})!=[[0]]:
        raise FileExistsError('Keep prior graph run immutable')
    for label,key in LABELS.values():
        client.query(f'CREATE CONSTRAINT role_bench_{key} IF NOT EXISTS FOR (n:{label}) REQUIRE (n.run_id,n.{key}) IS UNIQUE')
    client.query("CREATE (:RoleBenchRun {run_id:$run,status:'staging'})",{'run':run})
    for kind,(label,key) in LABELS.items():
        rows=facts[kind]
        for offset in range(0,len(rows),250):
            client.query(f'UNWIND $rows AS row CREATE (n:{label} {{run_id:$run}}) SET n += row',
                         {'run':run,'rows':rows[offset:offset+250]})
    for offset in range(0,len(facts['links']),250):
        client.query('''UNWIND $rows AS row MATCH (a:RoleBenchArticle {run_id:$run,article_key:row.article_key})
            MATCH (e:RoleBenchEvent {run_id:$run,event_id:row.event_id})
            CREATE (a)-[:ROLE_REPORTS {run_id:$run,ordinal:row.ordinal}]->(e)''',
            {'run':run,'rows':facts['links'][offset:offset+250]})
    client.query('''MATCH (e:RoleBenchEvent {run_id:$run})
        MATCH (p:RoleBenchPlace {run_id:$run,place_id:e.place_id}) CREATE (e)-[:ROLE_LOCATED_IN {run_id:$run}]->(p)''',{'run':run})


def validate_graph(client,facts,run):
    private_run(run)
    projections={'events':['event_id','first_published_at','total_fatalities','total_injuries','place_id'],
        'articles':['article_key','source','title','published_at'],
        'places':['place_id',*GEO,'level']}
    for kind,columns in projections.items():
        label,_=LABELS[kind]
        actual=client.query('MATCH (n:'+label+' {run_id:$run}) RETURN '+','.join('n.'+name for name in columns),{'run':run})
        expected=[[row[name] for name in columns] for row in facts[kind]]
        if sorted(map(canonical,actual))!=sorted(map(canonical,expected)):raise ValueError('Graph node facts differ: '+kind)
    actual=client.query('''MATCH (a:RoleBenchArticle {run_id:$run})-[r:ROLE_REPORTS {run_id:$run}]->(e:RoleBenchEvent {run_id:$run})
        RETURN r.ordinal,a.article_key,e.event_id''',{'run':run})
    expected=[[row['ordinal'],row['article_key'],row['event_id']] for row in facts['links']]
    if sorted(map(canonical,actual))!=sorted(map(canonical,expected)):raise ValueError('Graph relationship facts differ')
    actual=client.query('''MATCH (e:RoleBenchEvent {run_id:$run})-[:ROLE_LOCATED_IN {run_id:$run}]->(p:RoleBenchPlace {run_id:$run})
        RETURN e.event_id,p.place_id''',{'run':run})
    if sorted(map(canonical,actual))!=sorted(canonical([row['event_id'],row['place_id']]) for row in facts['events']):
        raise ValueError('Graph geography relationships differ')
    client.query("MATCH (n:RoleBenchRun {run_id:$run}) SET n.status='ready'",{'run':run})
    return {'nodes':{kind:len(facts[kind]) for kind in LABELS},'reports':len(facts['links']),
        'location_edges':len(facts['events']),'status':'passed'}


SQL_QUERIES={
    'event_evidence':'''SELECT e.event_id,count(l.article_key),min(a.published_at),max(a.published_at)
        FROM events e LEFT JOIN event_articles l ON l.event_id=e.event_id
        LEFT JOIN articles a ON a.article_key=l.article_key GROUP BY e.event_id''',
    'country_casualties':'''SELECT country,count(*),sum(total_fatalities),sum(total_injuries) FROM events GROUP BY country''',
    'source_event_evidence':'''SELECT a.source,count(l.article_key),count(DISTINCT l.event_id)
        FROM articles a LEFT JOIN event_articles l ON l.article_key=a.article_key GROUP BY a.source''',
}
CYPHER_QUERIES={
    'event_evidence':'''MATCH (e:RoleBenchEvent {run_id:$run})
        OPTIONAL MATCH (a:RoleBenchArticle {run_id:$run})-[:ROLE_REPORTS {run_id:$run}]->(e)
        RETURN e.event_id,count(a),min(a.published_at),max(a.published_at)''',
    'country_casualties':'''MATCH (e:RoleBenchEvent {run_id:$run})-[:ROLE_LOCATED_IN {run_id:$run}]->(p:RoleBenchPlace {run_id:$run})
        RETURN p.country,count(e),CASE WHEN count(e.total_fatalities)=0 THEN null ELSE sum(e.total_fatalities) END,
        CASE WHEN count(e.total_injuries)=0 THEN null ELSE sum(e.total_injuries) END''',
    'source_event_evidence':'''MATCH (a:RoleBenchArticle {run_id:$run})
        OPTIONAL MATCH (a)-[:ROLE_REPORTS {run_id:$run}]->(e:RoleBenchEvent {run_id:$run})
        RETURN a.source,count(e),count(DISTINCT e.event_id)''',
}
