"""Re-extract confirmed English reports into an isolated, reviewable trial."""
import json
import hashlib
from collections import Counter
from datetime import datetime,timezone
from pathlib import Path
import sys

ROOT=Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT/'src'))
import polars as pl
from a2.config import atomic_json
from config.extractors import EXTRACT_SCHEMA
from extractors.accident import extract_accident
from events.adapter import prepare_article


def main():
    pointer=json.loads((ROOT/'data_artifacts/dashboard_current.json').read_text(encoding='utf-8'))
    from a2.serving import published_accidents
    catalog, database = published_accidents(ROOT/'data_artifacts'/pointer['path'])
    scope=catalog.filter((pl.col('language')=='en') & (pl.col('accident_label')=='accident') & ~pl.col('is_duplicate'))
    home=ROOT/'data_artifacts/geography_review'/datetime.now(timezone.utc).strftime('trial_%Y%m%d_%H%M%S')
    home.mkdir(parents=True)
    from dataclasses import asdict
    outputs=[];changes=[];counts=Counter();decisions=Counter()
    for index,row in enumerate(scope.iter_rows(named=True),1):
        result=extract_accident(row['title'],row.get('description'),row.get('content'),language='en',published_at=row.get('pub_date'),source=row.get('source'))
        extracted=asdict(result);extracted['evidence_json']=json.dumps(extracted.pop('evidence'),ensure_ascii=False)
        updated={**row,**extracted};outputs.append(updated)
        counts['method_'+str(result.country_method or 'unknown')]+=1
        if row.get('country') is None:
            counts['country_missing_before']+=1
            counts['country_recovered' if result.country else 'country_still_missing']+=1
        else:
            counts['known_country_before']+=1
            if row['country']!=result.country:counts['known_country_changed']+=1
        new=prepare_article(updated,reference=f'geography_trial:{index}')
        decisions.update(new['reasons'])
        if any(row.get(field)!=updated.get(field) for field in ('country','region','city')):
            changes.append(dict(article_key=row['article_key'],title=row['title'],link=row['link'],
                                description=row.get('description'),content=row.get('content'),
                                before={field:row.get(field) for field in ('country','region','city')},
                                after={field:updated.get(field) for field in ('country','region','city')},
                                evidence=result.evidence,matching_blockers=new['reasons']))
        if index%100==0:print(f'[Geography trial] {index}/{scope.height}',flush=True)
    pl.DataFrame(outputs,infer_schema_length=None).write_parquet(home/'extracted.parquet')
    (home/'changes.jsonl').write_text(''.join(json.dumps(v,ensure_ascii=False,default=str)+'\n' for v in changes),encoding='utf-8')
    summary=dict(input_snapshot=pointer['path'],reports=scope.height,counts=dict(counts),matching_blockers=dict(decisions),
                 changed_geography=len(changes),published=False,output=str(home),
                 code_sha256={name:hashlib.sha256((ROOT/name).read_bytes()).hexdigest()
                              for name in ('src/extractors/geography.py','src/extractors/english.py','src/config/geonames_admin1.json','src/config/geonames_supplement.json','src/extractors/publisher_country.py','src/config/publisher_countries.json')})
    atomic_json(home/'summary.json',summary)
    atomic_json(ROOT/'data_artifacts/geography_review/latest_trial.json',summary)
    print(json.dumps(summary,ensure_ascii=False),flush=True)


if __name__=='__main__':main()
