"""Counterfactual for the fixed cohort of eleven one-sided entries; no trading."""
import collections,datetime as dt,json
from decimal import Decimal as D,getcontext,ROUND_HALF_UP,ROUND_DOWN
from pathlib import Path
getcontext().prec=70
root=Path(__file__).resolve().parents[1];docs=root/'docs'
x=json.loads((docs/'all-single-leg-consistency-latest-snapshot.json').read_text(encoding='utf-8'))
cohort=json.loads((docs/'all-single-leg-consistency-result.json').read_text(encoding='utf-8'))['rows']
keys={(r['window'],r['direction']) for r in cohort};orders={};entries={};fills={}
for r in x['records']:
 if r['kind']=='durable_intent':
  i=r['body']['intent'];k=(i['key']['window'],i['key']['direction'])
  for vi,o in enumerate(r['body']['orders']):
   if o:orders[o['hash']]=(k,vi,i['kind'])
  if i['kind']=='entry':entries[k]=i
 elif 'Fill' in r['body']:
  f=r['body']['Fill']
  if f['confirmed']:fills[(f['order_hash'],f['trade_id'],f['log_index'])]=f
amounts=collections.defaultdict(lambda:{'net':[D(0),D(0)],'cost':[D(0),D(0)]})
for f in fills.values():
 k,vi,kind=orders[f['order_hash']]
 if kind not in ['entry','entry_retry']:continue
 def a(n):return D(f['exact'][n])/D(10)**18 if f.get('exact') else D(f[n])/D(10)**9
 amounts[k]['net'][vi]+=a('gross')-a('fee_shares');amounts[k]['cost'][vi]+=a('cash_debit')
rows=[]
for k in sorted(keys):
 i=entries[k];a=amounts[k];assert sum(q>0 for q in a['net'])==1
 vi=next(v for v in range(2) if a['net'][v]==0);leg=i['legs'][vi]
 price=D(leg['price'])/10**9
 principal=D(leg.get('entry_cash',leg['price']*leg['quantity']//10**9))/10**9
 gross=principal/price;assert gross==5
 fee_nominal= D('.02')*min(price,1-price)*gross if vi==0 else (D('.07')*price*(1-price)*gross).quantize(D('.00001'),rounding=ROUND_HALF_UP)
 outcomes=[0,1] if k[1]=='predict_yes' else [1,0];pay=[];results=[]
 for v,venue in enumerate(['predict','poly']):
  r=x['resolutions'][f'{venue}-{k[0]}.json']['resolution'];assert r['confirmed']
  arr=r['payouts'];pay.append(D(arr[outcomes[v]])/10**9)
  results.append('涨' if arr==[10**9,0] else '跌' if arr==[0,10**9] else str(arr))
 p=next(p for p in x['pairs'].values() if (p['key']['window'],p['key']['direction'])==k)
 exact={n:[D(v)/D(10)**18 for v in vs] for n,vs in p['exact'].items()}
 assert a['cost']==exact['cash_cost']
 actual=sum(exact['sale_net'])+sum(exact['entitlement'])-sum(exact['cash_cost'])
 scenarios={}
 for label,discount in [('standard_fee',D(1)),('observed_predict_discount',D('.9'))]:
  fee=fee_nominal*(discount if vi==0 else D(1));net=a['net'].copy();cost=a['cost'].copy()
  if vi==0:net[vi]=(gross-fee/price).quantize(D('1e-18'),rounding=ROUND_DOWN);cost[vi]=principal
  else:net[vi]=gross;cost[vi]=principal+fee
  payout=sum(net[v]*pay[v] for v in range(2))
  scenarios[label]={'net':net,'cost':sum(cost),'payout':payout,'pnl':payout-sum(cost),'missing_fee':fee}
 rows.append({'window':k[0],'time':dt.datetime.fromtimestamp(k[0]).strftime('%H:%M'),'direction':'Predict涨＋Poly跌' if k[1]=='predict_yes' else 'Predict跌＋Poly涨',
              'results':results,'missing_venue':['predict','poly'][vi],'assumed_price':price,'assumed_gross_shares':gross,
              'actual':actual,'scenarios':scenarios})
summary={'count':len(rows),'actual':sum(r['actual'] for r in rows)}
for label in ['standard_fee','observed_predict_discount']:
 summary[label]={'pnl':sum(r['scenarios'][label]['pnl'] for r in rows),
                 'cost':sum(r['scenarios'][label]['cost'] for r in rows),
                 'payout':sum(r['scenarios'][label]['payout'] for r in rows),
                 'wins':sum(r['scenarios'][label]['pnl']>0 for r in rows),
                 'losses':sum(r['scenarios'][label]['pnl']<0 for r in rows)}
summary['same_result_pnl']=sum(r['scenarios']['observed_predict_discount']['pnl'] for r in rows if r['results'][0]==r['results'][1])
summary['different_result_pnl']=sum(r['scenarios']['observed_predict_discount']['pnl'] for r in rows if r['results'][0]!=r['results'][1])
summary['difference_vs_actual']=summary['observed_predict_discount']['pnl']-summary['actual']
(docs/'single-leg-assume-both-filled-result.json').write_text(json.dumps({'summary':summary,'rows':rows},ensure_ascii=False,indent=2,default=str),encoding='utf-8')
lines=['# 单边开仓假设双边成交并全部交割','',
 '范围：上一轮核对的11组单边开仓。已成交侧保留真实净份额和买入成本；缺失侧假设在当时检测卖一价成交，使用原计划本金，得到5份毛份额。Predict买入费从份额扣，Poly买入费按现金增加成本。两边全部交割，删除实际应急卖出收入及卖出手续费。', '',
 '缺失侧是假设成交，成交价格、滑点及能否成交均不可验证。主估算沿用该账户历史成交显示的Predict手续费九折，同时给出不打折结果；无Gas，结算权益不等于已赎回现金。', '',
 '| 场次 | 买入组合 | Predict / Poly结算 | 实际盈亏 U | 假设双边成交后交割 U |','|---|---|---|---:|---:|']
for r in rows:lines.append(f"| {r['time']} | {r['direction']} | {' / '.join(r['results'])} | {r['actual']:+.4f} | {r['scenarios']['observed_predict_discount']['pnl']:+.4f} |")
lines+=['',f"实际合计 {summary['actual']:+.6f} U；假设双边成交后交割合计 {summary['observed_predict_discount']['pnl']:+.6f} U；变化 {summary['difference_vs_actual']:+.6f} U。",'',
 f"缺失侧不享受Predict手续费九折时：{summary['standard_fee']['pnl']:+.6f} U。",'',
 '手续费公式依据：[Predict官方手续费](https://docs.predict.fun/the-basics/predict-fees-and-limits)、[Polymarket官方手续费](https://docs.polymarket.com/trading/fees)。已成交侧直接使用已核实成交，不用公式替换真实费用。']
(docs/'SINGLE_LEG_ASSUME_BOTH_FILLED.md').write_text('\n'.join(lines)+'\n',encoding='utf-8')
print(json.dumps(summary,ensure_ascii=False,indent=2,default=str))
for r in rows:print(r['time'],r['direction'],r['results'],f"{r['scenarios']['observed_predict_discount']['pnl']:+.6f}")
