"""BBO threshold opportunities for the eight historical one-sided entries."""
import collections,datetime as dt,heapq,json
from decimal import Decimal as D, getcontext, ROUND_CEILING
from pathlib import Path
getcontext().prec=65
root=Path(__file__).resolve().parents[1];docs=root/'docs'
x=json.loads((docs/'single-leg-quote-history-20260922.json').read_text(encoding='utf-8'))
ledger=json.loads((docs/'all-live-trades-20260922-snapshot.json').read_text(encoding='utf-8'))
analysis=json.loads((docs/'all-live-trades-20260922-analysis.json').read_text(encoding='utf-8'))
tz=dt.timezone(dt.timedelta(hours=8))
def tm(ns):return dt.datetime.fromtimestamp(ns/1e9,tz).isoformat(timespec='milliseconds')
def key(i):return(i['key']['window'],i['key']['direction'])
entries={key(r['body']['intent']):r['body'] for r in ledger['records'] if r['kind']=='durable_intent' and r['body']['intent']['kind']=='entry'}
fills={}
for r in ledger['records']:
 if r['kind']=='verified_fact' and 'Fill' in r['body']:
  f=r['body']['Fill']
  if f['confirmed']:fills[(f['order_hash'],f['trade_id'],f['log_index'])]=f
targets=[r for r in analysis['trades'] if not r['has_tp'] and r['category']!='持有结算']
result=[]
for case in targets:
 w=case['window'];direction='predict_yes' if 'Predict涨' in case['direction'] else 'predict_no'
 b=entries[(w,direction)];i=b['intent'];start=i['signal_utc_ns'];end=(w+300)*10**9
 prices=[];estimated=[]
 for vi,o in enumerate(b['orders']):
  fs=[f for f in fills.values() if f['order_hash']==o['hash']]
  gross=D(0);principal=D(0)
  for f in fs:
   a={k:D(f['exact'][k])/10**18 if f.get('exact') else D(f[k])/10**9 for k in ['gross','cash_debit','fee_cash']}
   gross+=a['gross'];principal+=a['cash_debit']-a['fee_cash']
  prices.append(principal/gross if gross else D(i['legs'][vi]['price'])/10**9)
  estimated.append(not bool(gross))
 target=D(i['policy']['bid_sum'])
 if i.get('fill_based_tp') and sum(prices)>=D('.87'):
  target=sum(prices).quantize(D('.000000001'),rounding=ROUND_CEILING)+D('.10')
 outcomes=['YES','NO'] if direction=='predict_yes' else ['NO','YES']
 known_hashes={o['hash'] for vi,o in enumerate(b['orders']) if not estimated[vi]}
 known_confirmed_ns=min(r['utc_ns'] for r in ledger['records'] if r['kind']=='verified_fact' and 'Fill' in r['body'] and r['body']['Fill']['confirmed'] and r['body']['Fill']['order_hash'] in known_hashes)
 d=x['windows'][str(w)];items=[]
 items.append((start,2,0,0,None))
 for vi,v in enumerate(['predict','poly']):
  items.extend((q[0],0,q[7],vi,q) for q in d['streams'][v+'_'+outcomes[vi]])
 for ei,e in enumerate(d['events']):
  if e['venue'] in ['predict','poly']:items.append((e['recv_ts_ns'],1,ei,['predict','poly'].index(e['venue']),e))
 items.sort(key=lambda a:a[:3]);last=[None,None];conn=[None,None];blocked=[True,True]
 maxima=None;freshmax=None;first={};counts=collections.Counter();gaps=[]
 def point(t):
  if any(q is None for q in last) or any(blocked):return None
  if any(q[6]!=conn[vi] for vi,q in enumerate(last)):return None
  if any(q[2] is None or q[3] is None or D(q[2])<=0 or D(q[3])<=0 for q in last):return None
  return {'ns':t,'time':tm(t),'sum':str(sum(D(q[2]) for q in last)),
          'bids':[q[2] for q in last],'sizes':[q[3] for q in last],
          'quote_change_age_ms':[(t-q[0])/1e6 for q in last],
          'after_signal_seconds':(t-start)/1e9}
 for t,kind,_,vi,z in items:
  if t>=end:break
  if kind==0:
   last[vi]=z
   if vi==0 and z[6]==conn[vi]:blocked[vi]=False
   # First quote after initial/reconnected subscription is a full snapshot.
   if vi==1 and z[6]==conn[vi] and blocked[vi]=='connection':blocked[vi]=False
  elif kind==1:
   event=z['kind']
   if event in ['gap','stream_end']:blocked[vi]=True
   elif event=='connected':conn[vi]=z['detail'];blocked[vi]='connection';last[vi]=None
   elif z['detail']==outcomes[vi]:
    if event=='resync_pending':blocked[vi]=True
    elif event=='resync_complete':blocked[vi]=False
   if start<=t<end:
    counts[z['venue']+':'+event]+=1
    if event=='gap':gaps.append(z)
  if t<start:continue
  p=point(t)
  if p is None:continue
  if maxima is None or D(p['sum'])>D(maxima['sum']):maxima=p
  fresh=max(p['quote_change_age_ms'])<=1000
  if fresh and (freshmax is None or D(p['sum'])>D(freshmax['sum'])):freshmax=p
  for name,line in [('fixed097',D('.97')),('estimated_policy',target)]:
   if D(p['sum'])>=line:
    first.setdefault(name,p)
    if fresh:first.setdefault(name+'_fresh',p)
    if fresh and t>=known_confirmed_ns:first.setdefault(name+'_after_known_confirmation',p)
    for seconds in [1,2,5,10]:
     if fresh and t>=start+seconds*10**9:first.setdefault(name+'_after_'+str(seconds)+'s',p)
 # Gap may already be active at entry (not counted by in-interval gap events).
 connection_intervals=[]
 for vi,v in enumerate(['predict','poly']):
  gap_start=None
  for e in d['events']:
   if e['venue']!=v:continue
   if e['kind']=='gap':gap_start=e['recv_ts_ns']
   elif e['kind']=='connected' and gap_start is not None:
    if gap_start<end and e['recv_ts_ns']>start:connection_intervals.append({'venue':v,'start':tm(max(start,gap_start)),'end':tm(min(end,e['recv_ts_ns']))})
    gap_start=None
 result.append({'time':case['time'],'window':w,'direction':case['direction'],'signal':tm(start),
  'fill_based_tp':i.get('fill_based_tp',False),'entry_prices':list(map(str,prices)),
  'known_leg_confirmed_time':tm(known_confirmed_ns),
  'price_estimated':estimated,'estimated_target':str(target),'max_valid':maxima,'max_both_changed_1s':freshmax,
  'first':first,'connection_gaps':connection_intervals,'event_counts':dict(counts)})
out={'method':'as-of BBO by Japan receipt time; exclude disconnect/resync-pending states; only positive bid and size; signal to window end; <=1s both-change sensitivity',
 'fixed097_hits':sum('fixed097' in r['first'] for r in result),
 'fixed097_fresh_hits':sum('fixed097_fresh' in r['first'] for r in result),
 'estimated_policy_hits':sum('estimated_policy' in r['first'] for r in result),
 'estimated_policy_fresh_hits':sum('estimated_policy_fresh' in r['first'] for r in result),
 'trades':result}
(docs/'single-leg-tp-opportunities-20260922.json').write_text(json.dumps(out,ensure_ascii=False,indent=2),encoding='utf-8')
print(json.dumps({k:v for k,v in out.items() if k!='trades'},ensure_ascii=False))
for r in result:print(json.dumps(r,ensure_ascii=False))
