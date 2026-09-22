import json
from collections import Counter
from decimal import Decimal
from datetime import datetime, timezone, timedelta
from pathlib import Path

root=Path(__file__).resolve().parents[1]
d=json.loads((root/'docs/tp-history-1790013900.json').read_text(encoding='utf-8-sig'))
start=1790014074942699579
end=1790014200000000000
def tm(ns):
    return datetime.fromtimestamp(ns/1e9,timezone(timedelta(hours=8))).isoformat(timespec='milliseconds')
last={}
points=[]
for r in sorted(d['rows'],key=lambda r:(r['recv_ts_ns'],r['id'])):
    t=r['recv_ts_ns']
    if t>=end: break
    last[r['venue']]=r
    if t<start or len(last)<2: continue
    a,b=last['predict'],last['poly']
    if a['bid_price'] is None or b['bid_price'] is None: continue
    points.append(dict(time=tm(t),ns=t,after_signal_s=(t-start)/1e9,
        sum=str(Decimal(a['bid_price'])+Decimal(b['bid_price'])),
        predict={k:a[k] for k in ['bid_price','bid_size','ask_price','recv_ts_ns','source_ts_ms','connection_id']},
        poly={k:b[k] for k in ['bid_price','bid_size','ask_price','recv_ts_ns','source_ts_ms','connection_id']},
        quote_age_ms=[(t-a['recv_ts_ns'])/1e6,(t-b['recv_ts_ns'])/1e6]))
hits=[p for p in points if Decimal(p['sum'])>=Decimal('.97')]
fresh=[p for p in hits if max(p['quote_age_ms'])<=1000]
report=dict(signal_time=tm(start),end_time=tm(end),row_counts=dict(Counter(r['venue'] for r in d['rows'])),
    replay_points=len(points),threshold_hit_points=len(hits),first_hit=hits[0] if hits else None,
    first_hit_both_changed_within_1s=fresh[0] if fresh else None,
    max_point=max(points,key=lambda p:Decimal(p['sum'])) if points else None,
    last_point=points[-1] if points else None,
    event_counts=dict(Counter(e['venue']+':'+e['kind'] for e in d['events'] if start<=e['recv_ts_ns']<end)),
    connection_events=[dict(e,local_time=tm(e['recv_ts_ns'])) for e in d['events'] if start<=e['recv_ts_ns']<end and not e['kind'].startswith('resync')],
    limitation='Japan recorded top-of-book changes, not Ireland trigger history. A Poly disconnect exists during the interval; no-hit cannot exclude unobserved prices.',
    initial_points=points[:2])
(root/'docs/tp-analysis-1790013900.json').write_text(json.dumps(report,indent=2),encoding='utf-8')
print(json.dumps(report,indent=2))
