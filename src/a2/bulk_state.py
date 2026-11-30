"""Vectorized journal writes for historical Kafka replay, with State semantics."""
import hashlib
import json

import polars as pl

from .state import State, CORE, observed_at, signature
from streaming.message import normalize_article
from streaming.pipeline import clean_article
from events.adapter import json_text
from preprocessors.rss_generic import parse_rss_date


class BulkState(State):
    def ingest(self, records):
        stats=dict(received=len(records),inserted=0,updated=0,unchanged=0,replayed=0,quarantined=0)
        if not records:return stats
        self.db.execute('BEGIN')
        registered=[]
        try:
            revision=self.meta('revision')
            offsets=pl.DataFrame([(r.topic,r.partition,r.offset) for r in records],
                schema={'topic':pl.String,'partition_id':pl.Int64,'offset_id':pl.Int64},orient='row').unique()
            self.db.register('history_offsets',offsets.to_arrow());registered.append('history_offsets')
            existing={(t,p,o):digest for t,p,o,digest in self.db.execute('''SELECT k.topic,k.partition_id,k.offset_id,k.message_fingerprint
                FROM kafka_messages k JOIN history_offsets h USING(topic,partition_id,offset_id)''').fetchall()}
            parsed=[];keys=set()
            for record in records:
                identity=(record.topic,record.partition,record.offset)
                digest=hashlib.sha256(record.value).hexdigest()
                if existing.get(identity) is not None:
                    if existing[identity]!=digest:raise RuntimeError('Kafka offset reused with different payload; restore broker or rebuild')
                    stats['replayed']+=1;continue
                existing[identity]=digest
                row=envelope=None;error=None
                try:
                    envelope=json.loads(record.value.decode('utf-8'));raw=envelope['article']
                    captured=observed_at(raw,envelope)
                    for field in ('description','content'):raw[field]=raw.get(field) or ''
                    raw['pub_date']=str(raw.get('pub_date') or '')
                    cleaned=clean_article(normalize_article(raw))
                    row={field:cleaned.get(field) for field in (*CORE,'article_key','normalized_url','language')}
                    row['pub_date']=row['pub_date'].isoformat();row['content']=row.get('content') or ''
                    row['_bronze_observed_at']=captured.isoformat() if captured else None
                    row['_body_observed_at']=row['_bronze_observed_at'] if row['content'] else None
                    keys.add(row['article_key'])
                except (ValueError,TypeError,KeyError) as failure:error=str(failure)
                parsed.append((record,identity,digest,envelope,row,error))
            old={key:(payload,digest,reference) for key,payload,digest,reference in self.db.execute(
                'SELECT article_key,payload,fingerprint,bronze_reference FROM raw_articles WHERE article_key IN (SELECT unnest(?))',
                [list(keys)]).fetchall()} if keys else {}
            writes={};ledger=[]
            for record,identity,message_digest,envelope,row,error in parsed:
                key=None;status='quarantined'
                if error is None:
                    try:
                        key=row['article_key'];previous=old.get(key)
                        prior=json.loads(previous[0]) if previous else None
                        captured=parse_rss_date(row['_bronze_observed_at'])
                        prior_date=parse_rss_date(prior.get('_bronze_observed_at')) if prior else None
                        stale=bool(prior_date and captured and captured<prior_date)
                        language=row['language']
                        if stale:
                            if row['content'] and not prior.get('content'):
                                row=dict(prior,content=row['content'],_body_observed_at=row['_body_observed_at'])
                            else:row=prior
                        elif prior and not row['content']:
                            row['content']=prior.get('content') or '';row['_body_observed_at']=prior.get('_body_observed_at')
                        row['language']=language;digest=signature(row)
                        changed=not previous or previous[1]!=digest
                        reference=envelope['bronze_reference'] if changed else previous[2]
                        if changed:
                            status='updated' if previous else 'inserted';stats[status]+=1;revision+=1
                        else:
                            status='stale_snapshot' if stale else 'unchanged';stats['unchanged']+=1
                        payload=json_text(row)
                        ever_changed=changed or bool(writes.get(key,('', '', '', False))[3])
                        writes[key]=(payload,digest,reference,ever_changed)
                        old[key]=(payload,digest,reference)
                    except (ValueError,TypeError,KeyError) as failure:error=str(failure);status='quarantined'
                if error is not None:stats['quarantined']+=1
                ledger.append((*identity,key,status,error,record.value.decode('utf-8',errors='replace') if error else None,message_digest))
            if writes:
                frame=pl.DataFrame([(key,*value) for key,value in writes.items()],schema={
                    'article_key':pl.String,'payload':pl.String,'fingerprint':pl.String,'bronze_reference':pl.String,'changed':pl.Boolean},orient='row')
                self.db.register('history_raw',frame.to_arrow());registered.append('history_raw')
                self.db.execute('''UPDATE raw_articles SET last_seen=now() FROM history_raw h
                    WHERE raw_articles.article_key=h.article_key AND h.changed''')
                self.db.execute('''INSERT INTO raw_articles(article_key,payload,fingerprint,bronze_reference)
                    SELECT article_key,payload::JSON,fingerprint,bronze_reference FROM history_raw
                    ON CONFLICT(article_key) DO UPDATE SET payload=excluded.payload,fingerprint=excluded.fingerprint,
                    bronze_reference=excluded.bronze_reference''')
            if ledger:
                frame=pl.DataFrame(ledger,schema={'topic':pl.String,'partition_id':pl.Int64,'offset_id':pl.Int64,
                    'article_key':pl.String,'status':pl.String,'error':pl.String,'raw_message':pl.String,'message_fingerprint':pl.String},orient='row')
                self.db.register('history_ledger',frame.to_arrow());registered.append('history_ledger')
                self.db.execute('''INSERT INTO kafka_messages SELECT * FROM history_ledger
                    ON CONFLICT(topic,partition_id,offset_id) DO UPDATE SET article_key=excluded.article_key,
                    status=excluded.status,error=excluded.error,raw_message=excluded.raw_message,message_fingerprint=excluded.message_fingerprint''')
            self.mark('revision',revision);self.db.execute('COMMIT')
        except BaseException:self.db.execute('ROLLBACK');raise
        finally:
            for name in registered:self.db.unregister(name)
        return stats
