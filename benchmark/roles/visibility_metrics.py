"""Post-hoc classification visibility metrics, never Kafka broker lag or SLA."""
from collections import defaultdict
import math


def summarize(rows,expected_rows=None):
    if not rows or expected_rows is not None and len(rows)!=expected_rows:
        raise ValueError('Missing visibility samples')
    keys=set();events=defaultdict(int);latencies=[];sent=[];ready=[]
    for row in rows:
        key=row['article_key']
        if not isinstance(key,str) or not key or key in keys:raise ValueError('Invalid/duplicate visibility key')
        keys.add(key)
        for name in ('sent','ready','latency'):
            value=row[name]
            if isinstance(value,bool) or not isinstance(value,(int,float)) or not math.isfinite(value):
                raise ValueError('Non-finite or non-numeric visibility timestamp/latency')
        if row['ready']<row['sent'] or row['latency']!=row['ready']-row['sent']:
            raise ValueError('Inconsistent visibility latency')
        events[row['sent']]+=1;events[row['ready']]-=1
        sent.append(row['sent']);ready.append(row['ready']);latencies.append(row['latency'])
    pending=peak=0
    # Apply all events at each timestamp together: an immediate zero-latency
    # message must not create a fictitious peak waiting population.
    for timestamp in sorted(events):
        pending+=events[timestamp]
        if pending<0:raise ValueError('Visibility accounting became negative')
        peak=max(peak,pending)
    if pending:raise ValueError('Visibility accounting did not close')
    latencies.sort();release=max(sent)-min(sent);window=max(ready)-min(sent)
    return {'samples':len(rows),'producer_release_span_s':release,
        'observed_release_rate_per_s':(len(rows)-1)/release if release>0 and len(rows)>1 else None,
        'first_send_to_last_visible_s':window,
        'observed_visible_rate_per_s':len(rows)/window if window>0 else None,
        'drain_after_last_send_s':max(0,max(ready)-max(sent)),
        'latency_p50_s':latencies[int((len(rows)-1)*.5)],
        'latency_p95_s':latencies[int((len(rows)-1)*.95)],
        'latency_p99_s':latencies[int((len(rows)-1)*.99)],
        'peak_sent_not_yet_visible':peak,
        'scope':'First classified private publication per article; pending visibility includes processing/publish, is not Kafka consumer lag, and does not prove label accuracy or browser latency'}
