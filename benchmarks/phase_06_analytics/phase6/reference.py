"""Pure logical filters and before/after checks. Raw results stay local."""
import json
import unicodedata
from collections import Counter, defaultdict
import polars as pl
from .inventory import digest


def normalize(text, fold=False):
    value = unicodedata.normalize("NFC", text or "").casefold()
    if fold:
        return "".join(c for c in unicodedata.normalize("NFD",value.replace("đ","d"))
                       if not unicodedata.combining(c))
    return value


def keywords(articles, links, term, fold=False, offset=0, limit=10):
    needle = normalize(term,fold)
    keys = sorted(k for k,t,d in articles.select("article_key","title","description").iter_rows()
                  if needle in normalize((t or "")+" "+(d or ""),fold))
    events = sorted(set(links.filter(pl.col("article_key").is_in(keys))["event_id"]))
    return dict(term=term, fold=fold, offset=offset, limit=limit, articles=len(keys), events=len(events),
                article_page=keys[offset:offset+limit], event_page=events[offset:offset+limit])


def select(events, articles, links, params):
    expr = pl.lit(True)
    for key, value in params.items():
        if key in ("source","language"):
            continue
        if key == "start":
            expr &= pl.col("first_published_at").dt.date() >= pl.lit(value).str.to_date()
        elif key == "end":
            expr &= pl.col("first_published_at").dt.date() < pl.lit(value).str.to_date()
        elif key == "vehicle":
            expr &= pl.col("vehicles_involved").str.json_decode(pl.List(pl.String)).list.contains(value)
        elif key == "multi":
            expr &= pl.col("article_count") > 1
        elif key == "fatal_min":
            expr &= pl.col("total_fatalities") >= value
        else:
            expr &= pl.col(key).is_null() if value is None else pl.col(key)==value
    member = {k:v for k,v in params.items() if k in ("source","language")}
    if member:
        keys = articles.filter(**member)["article_key"].to_list()
        ids = links.filter(pl.col("article_key").is_in(keys))["event_id"].unique().to_list()
        expr &= pl.col("event_id").is_in(ids)
    return events.filter(expr).sort(["first_published_at","event_id"],descending=[True,False],nulls_last=True)


def detail(events, articles, links, event_id):
    summary = events.filter(event_id=event_id).row(0,named=True)
    members = links.filter(event_id=event_id).join(articles,on="article_key").sort("article_key")
    if members.height != summary["article_count"] or members["article_key"].n_unique()!=members.height:
        raise ValueError("Inconsistent article count")
    result = []
    for row in members.iter_rows(named=True):
        payload = json.loads(row["extraction_payload"])
        result.append({k:row[k] for k in ("article_key","source","title","url","published_at","decision")} |
                      {k:payload.get(k) for k in ("evidence_json","verified","review_reasons")})
    return dict(event=summary,members=result)


def search(e,a,l):
    terms = [keywords(a,l,s,f,o) for s,f,o in [
        ("tai nạn",False,0),("TAI NẠN",False,0),("tai nan",True,0),
        ("crash",False,0),("CRASH",False,10),("zzzzzz00000",False,0)]]
    assert terms[0]["article_page"]==terms[1]["article_page"]
    top = e.sort(["article_count","event_id"],descending=[True,False]).row(0,named=True)
    member = a.join(l.filter(event_id=top["event_id"]),on="article_key").sort("article_key").row(0,named=True)
    sample = detail(e,a,l,top["event_id"])
    city = e.filter(pl.col("city").is_not_null()).row(0,named=True)
    vehicle = Counter(v for raw in e["vehicles_involved"] for v in json.loads(raw or "[]")).most_common(1)[0][0]
    country = Counter(e["country"]).most_common(1)[0][0]
    cases = [{},dict(country=country),dict(city=city["city"],country=city["country"]),
             dict(start="2026-11-30",end="2026-12-01"),dict(start="2025-01-01",end="2027-01-01"),
             dict(country="__absent__"),dict(total_injuries=None),dict(multi=True),
             dict(language=member["language"],source=member["source"],country=top["country"]),
             dict(vehicle=vehicle),dict(fatal_min=1),dict(language="en",start="2026-01-01",fatal_min=1)]
    rows = []
    for p in cases:
        ids = select(e,a,l,p)["event_id"].to_list()
        rows.append(dict(params=p,count=len(ids),fraction=len(ids)/len(e),ids_sha256=digest(ids),page=ids[:10]))
    n = sum(bool(x["count"]) for x in rows)
    common = dict(source="Gold canonical events, articles, event_articles", status="READY",
                  limits="Trong snapshot đã công bố, không bao gồm toàn văn ngoài Gold.",
                  improve="Cố định phiên bản chuẩn hóa Unicode và cursor theo snapshot.")
    return {
        "H1":dict(common,name="Tìm từ khóa",question="Truy vấn song ngữ trả về bao nhiêu bài và vụ?",
                  fields="article_key, title, description, event_id",operations="Normalize, substring, semi-join, distinct, page",
                  rules="NFC casefold, tùy chọn bỏ dấu và đ → d. Sắp ID tăng rồi lấy offset, limit.",
                  insight=f"‘crash’ khớp {terms[3]['articles']} bài và {terms[3]['events']} vụ. Bài chờ ghép vẫn tìm được theo bài.",
                  total=len(a),eligible=a.filter(pl.col("title").is_not_null()|pl.col("description").is_not_null()).height,rows=terms),
        "H2":dict(common,name="Bộ lọc kết hợp",question="Điều kiện nào thu hẹp tập sự kiện?",
                  fields="first_published_at, event_id, country, city, vehicles_involved, total_fatalities, total_injuries, article_count, source, language, article_key",
                  operations="AND, list contains, same-article EXISTS, order, page",
                  rules="[start,end) UTC. NULL tường minh. Ngày đăng đầu giảm, ID tăng, 10 dòng đầu.",
                  insight=f"{n}/{len(rows)} bộ lọc có kết quả. {country} giữ {rows[1]['fraction']:.1%} vụ, cần cả truy vấn rộng.",
                  total=len(e),eligible=len(e),rows=rows),
        "H3":dict(common,name="Chi tiết sự kiện",question="Có truy vết được tới từng bài không?",
                  fields="events.*, article_key, source, url, title, published_at, decision, extraction_payload",
                  operations="Lookup event_id, join members, validate unique keys and cardinality",
                  rules="Đối chiếu mọi số đếm. Chi tiết cục bộ theo article_key, verified NULL là chưa rõ.",
                  insight=f"Vụ nhiều bài nhất có {len(sample['members'])} bài từ {len(set(x['source'] for x in sample['members']))} nguồn. Đếm bài thay vụ sẽ làm lệch chỉ số.",
                  total=len(e),eligible=len(e),rows=[dict(event_id=top["event_id"],members=len(sample["members"]),detail_sha256=digest(sample))])
    },sample


def validate(e,a,l,r):
    members = Counter(l["event_id"])
    counts = dict(e.select("event_id","article_count").iter_rows())
    assigned, pending = set(l["article_key"]),set(r["article_key"])
    if (len(counts)!=len(e) or len(set(a["article_key"]))!=len(a) or members!=counts
            or len(assigned)!=len(l) or len(pending)!=len(r) or pending & assigned
            or (pending | assigned)!=set(a["article_key"]) or set(r["status"])!={"pending"}):
        raise ValueError("Invalid event partition")
    return dict(events=len(e),members=len(l),pending=len(r),articles=len(a))


def updates(e,a,l):
    # Counterfactual transitions over existing IDs, never persisted in the snapshot.
    groups = defaultdict(set)
    for event,key in l.select("event_id","article_key").iter_rows():
        groups[event].add(key)
    src = dict(a.select("article_key","source").iter_rows())
    target,other = sorted(groups)[:2]
    key = min(groups[target])
    def stats():
        pairs = sorted((k,v,src[v]) for k in groups for v in groups[k])
        assert len({v for _,v,_ in pairs})==len(pairs)
        return dict(events=len(groups),members=len(pairs),by_source=digest(sorted(set((s,k) for k,_,s in pairs))),
                    membership=digest(pairs))
    cache = groups.pop(other)
    trace = [dict(action="baseline",**stats())]
    groups[other]=cache
    trace.append(dict(action="insert",**stats()))
    src[key]=next(s for s in src.values() if s!=src[key])
    trace.append(dict(action="article_update",**stats()))
    groups[target].update(groups.pop(other))
    trace.append(dict(action="merge",**stats()))
    groups[other]={key}
    groups[target].remove(key)
    trace.append(dict(action="reassign",**stats()))
    del groups[other]
    trace.append(dict(action="delete",**stats()))
    return dict(target=target,other=other,article=key,new_source=src[key],steps=trace)
