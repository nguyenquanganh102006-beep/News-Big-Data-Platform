"""Generate per-engine design coverage. A row is not evidence of runtime correctness."""
from pathlib import Path
import csv

from phase6 import v2
from .queries import NATIVE


# Operation, client work, join, expected result.
DASHBOARD={
    "Q1":("count/sum/known","NULL restoration and coverage","none","event and article totals, known casualties"),
    "Q2":("bucket aggregation or UTC interval predicates","rates and period deltas","none","observed periods or A5 deltas"),
    "Q3":("country drill-down and grouped totals","rates and stable sort","none","country, region, province, city, method"),
    "Q4":("severity group, sums and counts","rates and stable sort","none","severity with known totals"),
    "Q5":("period, country, severity group","rates and stable sort","none","multidimensional totals"),
    "Q6":("source grouping and distinct count","stable sort","events","articles and distinct canonical events by source"),
    "Q7":("predicate, stable sort, offset and limit","UTC formatting","articles","ordered event page"),
    "Q8":("event ID and member projections","evidence JSON and membership check","members","one event with member articles or empty"),
    "Q9":("quality counts and cohort grouping","coverage and stage composition","none","missing counts and Silver/Gold cohorts"),
    "Q10":("Q1 and Q8 after commit","revision, evidence and visibility validation","members","AQ8 observations and watermark"),
    "AQ6.H2":("filter, matching member and ID sort","hash full ID sequence and slice validation page","articles","12 H2 cases"),
}
BACKEND={
    "AN0":("Mongo pipeline","$lookup + limit 1"),
    "AN1":("LazyFrame","semi join"),
    "AN2":("DuckDB SQL","IN subquery"),
    "AN3":("ClickHouse SQL FINAL","IN subquery"),
    "AN4":("Trino SQL, connector pushdown unverified","IN subquery"),
}


def index(engine,q):
    if engine=="AN1":
        return "Parquet statistics, no secondary index"
    if engine=="AN2":
        return "PK and zone maps, verify plan"
    if engine=="AN3":
        return "immutable _entity sort key, FINAL"
    return {"Q1":"scan","Q2":"first_published_at or day","Q3":"country/province",
            "Q6":"event_id and source/language","Q7":"p_member, country, publication",
            "Q8":"event_id and p_member","Q10":"event_id and p_member",
            "AQ6.H2":"country and p_member"}.get(q,"no index assumed")


def matrix():
    catalog=v2.catalog()
    for engine,(backend,semi) in BACKEND.items():
        for q in [*catalog,*(q for q in DASHBOARD if q not in catalog)]:
            if q in DASHBOARD:
                op,client,join,expected=DASHBOARD[q]
                if join in ("articles","events"):
                    join=semi+" on "+join
                if join=="members":
                    join="targeted probes + article_key merge in client"
            elif q in NATIVE:
                op="native groups and counts"
                client="catalog normalization, rates, order or histogram"
                join="load-time membership projection where required"
                expected=catalog[q]["result"]
            else:
                op="typed readback"
                client="hybrid catalog validation"
                join="client when required"
                expected=catalog[q]["result"]
                if q=="AQ7.I2":
                    op,join="independent Bronze rollup","none"
                if q=="AQ8":
                    op,join="incremental revision and readback","Q1/Q8 and full client validation"
            yield dict(version=3,engine=engine,query=q,
                       execution="native" if q in ("AQ1.A1","Q7") else "hybrid",
                       planned_pushdown=backend+" / "+op,client=client,index_candidate=index(engine,q),
                       join_strategy=join,expected=expected,correctness_S="WAITING_FOR_EXECUTION")


if __name__=="__main__":
    rows=list(matrix())
    file=Path(__file__).resolve().parents[1]/"config"/"query_execution_v3.csv"
    with file.open("w",encoding="utf8",newline="") as stream:
        writer=csv.DictWriter(stream,fieldnames=list(rows[0]),lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    print(file,len(rows))
