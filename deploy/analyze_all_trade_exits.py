"""Exact fixed-entry counterfactual: replace TP fills with final settlement only."""
import collections
import datetime as dt
from decimal import Decimal, getcontext, ROUND_DOWN
import json
import sys
from pathlib import Path

getcontext().prec = 80
root=Path(__file__).resolve().parents[1]
src=Path(sys.argv[1]) if len(sys.argv)>1 else root/'docs/all-live-trades-20260922-snapshot.json'
prefix=src.stem.removesuffix('-snapshot')
x=json.loads(src.read_text(encoding='utf-8'))
UNIT=Decimal(10)**18
tz=dt.timezone(dt.timedelta(hours=8))
def key(k):return (k['window'],k['direction'],k['tier'])
def timefmt(seconds):return dt.datetime.fromtimestamp(seconds,tz).strftime('%H:%M')
def settled(q,payout):return (q*payout).quantize(Decimal('0.000000000000000001'),rounding=ROUND_DOWN)
def amounts(f):
 return {n:Decimal(f['exact'][n])/UNIT if f.get('exact') else Decimal(f[n])/10**9
         for n in ['gross','fee_shares','cash_debit','cash_credit','fee_cash']}
orders={}; intents=collections.defaultdict(list); fills={}
for r in x['records']:
 if r['kind']=='durable_intent':
  b=r['body'];i=b['intent'];k=key(i['key']);intents[k].append(i)
  for vi,o in enumerate(b['orders']):
   if o:orders[o['hash']]=(k,vi,i['kind'])
 elif 'Fill' in r['body']:
  f=r['body']['Fill'];fid=(f['order_hash'],f['trade_id'],f['log_index'])
  if fid in fills:assert amounts(fills[fid])==amounts(f), ('conflicting fill',fid)
  if f['confirmed']:fills[fid]=f
 elif 'Invalidated' in r['body']:raise AssertionError('Invalidated fill requires separate canonical replay')
aggregates=collections.defaultdict(lambda: {'net':[Decimal(0),Decimal(0)],'sold':[Decimal(0),Decimal(0)],
 'cost':[Decimal(0),Decimal(0)],'sale':[Decimal(0),Decimal(0)],'sell_fee':[Decimal(0),Decimal(0)]})
for f in fills.values():
 k,vi,kind=orders[f['order_hash']];a=aggregates[k];q=amounts(f)
 if kind in ['entry','entry_retry']:
  a['net'][vi]+=q['gross']-q['fee_shares'];a['cost'][vi]+=q['cash_debit']
 else:
  a['sold'][vi]+=q['gross'];a['sale'][vi]+=q['cash_credit'];a['sell_fee'][vi]+=q['fee_cash']
rows=[];pending=[]
for p in sorted(x['pairs'].values(),key=lambda p:p['entered_ns']):
 if not p['completed_ns']:
  pending.append({'key':p['key'],'time':timefmt(p['key']['window'])+'–'+timefmt(p['key']['window']+300),
                  'buy_cost':sum(Decimal(v)/UNIT for v in p['exact']['cash_cost']),
                  'exit_class':p['exit_class'],'integrity_error':p['integrity_error']})
  continue
 assert p['mode']=='live' and not p['integrity_error'] and p['fees_verified'] and p['completed_ns'],p['key']
 k=key(p['key']);a=aggregates[k];e={n:[Decimal(v)/UNIT for v in vs] for n,vs in p['exact'].items()}
 for vi in range(2):
  assert a['net'][vi]-a['sold'][vi]==e['owned'][vi],('ownership',k,vi)
  assert a['cost'][vi]==e['cash_cost'][vi],('cost',k,vi)
  assert a['sale'][vi]==e['sale_net'][vi],('sale',k,vi)
 tp=any(i['kind']=='take_profit' for i in intents[k])
 selected=[0,1] if k[1]=='predict_yes' else [1,0]
 payouts=[];winners=[]
 for vi,v in enumerate(['predict','poly']):
  r=x['resolutions'].get(f'{v}-{k[0]}.json')
  if r and r['resolution']['confirmed']:
   arr=r['resolution']['payouts'];payouts.append(Decimal(arr[selected[vi]])/10**9)
   winners.append('涨' if arr==[10**9,0] else '跌' if arr==[0,10**9] else '各兑付0.5' if arr==[5*10**8,5*10**8] else str(arr))
   assert settled(e['owned'][vi],payouts[vi])==e['entitlement'][vi],('settlement',k,vi)
  else:payouts.append(None);winners.append('未公布')
 actual=sum(e['sale_net'])+sum(e['entitlement'])-sum(e['cash_cost'])
 hypothetical=actual
 if tp:
  assert all(v is not None for v in payouts),('TP resolution missing',k)
  hypothetical=sum(settled(a['net'][vi],payouts[vi]) for vi in range(2))-sum(a['cost'])
 sold_legs=sum(q>0 for q in a['sold'])
 if tp:category='双边止盈（含尾数结算）' if sold_legs==2 else '单边止盈＋剩余结算' if sold_legs==1 else '止盈未成交→结算'
 elif any(i['kind']=='emergency' for i in intents[k]):category='应急平仓' if sold_legs else '应急卖出未成交→结算'
 elif sum(q>0 for q in a['net'])<2:category='单边开仓→结算'
 else:category='持有结算'
 rows.append({'window':k[0],'time':timefmt(k[0])+'–'+timefmt(k[0]+300),
  'direction':'Predict涨＋Poly跌' if k[1]=='predict_yes' else 'Predict跌＋Poly涨',
  'category':category,'has_tp':tp,'sold_legs':sold_legs,'initial_net':a['net'],
  'buy_cost':sum(a['cost']),'sale_net':sum(a['sale']),'actual_entitlement':sum(e['entitlement']),
  'avoided_sell_fee':sum(a['sell_fee']) if tp else Decimal(0),
  'winners':winners,'actual_pnl':actual,'hold_tp_pnl':hypothetical,'difference':hypothetical-actual})
def stats(rs,field):
 vals=[r[field] for r in rs]
 return {'count':len(vals),'pnl':sum(vals),'wins':sum(v>0 for v in vals),
         'losses':sum(v<0 for v in vals),'flat':sum(v==0 for v in vals)}
tp=[r for r in rows if r['has_tp']]
summary={'snapshot':dt.datetime.fromtimestamp(x['snapshot_utc_ns']/10**9,tz).isoformat(),
 'all_recorded_pairs':len(x['pairs']),'distinct_windows':len({p['key']['window'] for p in x['pairs'].values()}),
 'pending_count':len(pending),'pending':pending,
 'all_actual':stats(rows,'actual_pnl'),'all_tp_as_settlement':stats(rows,'hold_tp_pnl'),
 'tp_actual':stats(tp,'actual_pnl'),'tp_as_settlement':stats(tp,'hold_tp_pnl'),
 'tp_delta':sum(r['difference'] for r in tp),
 'tp_better_hold':sum(r['difference']>0 for r in tp),'tp_better_actual':sum(r['difference']<0 for r in tp),
 'avoided_sell_fee':sum(r['avoided_sell_fee'] for r in tp),
 'categories':dict(collections.Counter(r['category'] for r in rows)),
 'tp_both_sold_actual':stats([r for r in tp if r['sold_legs']==2],'actual_pnl'),
 'tp_both_sold_settlement':stats([r for r in tp if r['sold_legs']==2],'hold_tp_pnl')}
summary['settlement_only_actual']=stats([r for r in rows if r['category']=='持有结算'],'actual_pnl')
summary['abnormal_entry_actual']=stats([r for r in rows if not r['has_tp'] and r['category']!='持有结算'],'actual_pnl')
summary['delta_without_largest_benefit']=summary['tp_delta']-max(r['difference'] for r in tp)
out=root/'docs'/f'{prefix}-analysis.json'
out.write_text(json.dumps({'summary':summary,'trades':rows},ensure_ascii=False,indent=2,default=str),encoding='utf-8')
def money(v):return f'{v:+.4f}'
lines=['# 全部实盘交易：实际退出与取消止盈比较','',f"数据截止：{summary['snapshot']}（北京时间）。",'',
 '口径：服务器 live 流水中的每场、每方向组合；保留实际入场成交及买入手续费，只将止盈卖出替换为持有实际净份额到两平台各自最终结算。应急卖出维持原样。实际收益使用已确认成交和结算权益，不等同于已赎回现金。未计链上 Gas。', '',
 '已按订单及成交编号去重，逐平台校验买入净份额减卖出份额等于剩余持仓、买入支出及卖出净收入等于精确账本、剩余份额乘最终兑付比例等于结算权益；全部通过。', '',
 '## 汇总','', '| 范围 | 实际收益 U | 取消止盈后 U | 变化 U | 实际盈利组数 | 取消止盈后盈利组数 |',
 '|---|---:|---:|---:|---:|---:|']
for label,rs in [('全部组合',rows),('有止盈指令的组合',tp),('其中双边卖出有成交',[r for r in tp if r['sold_legs']==2])]:
 aa=stats(rs,'actual_pnl');bb=stats(rs,'hold_tp_pnl')
 lines.append(f"| {label}（{len(rs)}组） | {money(aa['pnl'])} | {money(bb['pnl'])} | {money(bb['pnl']-aa['pnl'])} | {aa['wins']} | {bb['wins']} |")
lines+=['',f"共记录 {len(x['pairs'])} 组，对应 {summary['distinct_windows']} 个不同场次。已完成 {len(rows)} 组，未完成 {len(pending)} 组。未完成组合不按亏掉本金计算。",'',
 f"正常持有结算 {summary['settlement_only_actual']['count']} 组，实际收益 {money(summary['settlement_only_actual']['pnl'])} U；单边开仓异常 {summary['abnormal_entry_actual']['count']} 组，实际净收益 {money(summary['abnormal_entry_actual']['pnl'])} U（包括其中盈利组，全部保留实际结果）。",'',
 f"止盈组改为结算后，{summary['tp_better_hold']} 组变好、{summary['tp_better_actual']} 组变差。少支付卖出手续费 {summary['avoided_sell_fee']:.4f} U，已包含在收益差中，不再次相加。",'',
 f"用于观察结果集中程度：去掉取消止盈受益最大的单组后，其余止盈组改为结算的净变化是 {money(summary['delta_without_largest_benefit'])} U。这不是事后剔除该笔的策略建议。",'',
 '入场份额按实际成交和份额手续费计算，两边可能不相等。结算使用两平台各自真实兑付比例，包括0.5兑付的特殊结果。']
lines+=['','## 止盈组合逐笔比较','','| 场次 | 买入方向 | 实际退出 | Predict / Poly最终结果 | 实际盈亏 U | 改为结算 U | 变化 U |','|---|---|---|---|---:|---:|---:|']
for r in tp:lines.append(f"| {r['time']} | {r['direction']} | {r['category']} | {' / '.join(r['winners'])} | {money(r['actual_pnl'])} | {money(r['hold_tp_pnl'])} | {money(r['difference'])} |")
lines+=['','## 所有实盘组合','','| 场次 | 方向 | 实际买入净份额 Predict / Poly | 实际退出 | 实际盈亏 U | 取消止盈后 U |','|---|---|---|---|---:|---:|']
for r in rows:lines.append(f"| {r['time']} | {r['direction']} | {r['initial_net'][0]:.6f} / {r['initial_net'][1]:.6f} | {r['category']} | {money(r['actual_pnl'])} | {money(r['hold_tp_pnl'])} |")
if pending:
 lines+=['','## 未完成组合','','| 场次 | 方向 | 已投入成本 U |','|---|---|---:|']
 for p in pending:lines.append(f"| {p['time']} | {p['key']['direction']} | {p['buy_cost']:.6f} |")
lines+=['','## 限制','','这是固定实际入场样本的退出方式对比，不是从头重跑完整策略。改变持仓时间可能改变后续可用余额、风险暂停和后续进场机会；历史版本也有差异。因此结果不能直接当作改策略后的未来收益。纳入对比的止盈组合均取得两边已确认结算，单边开仓异常的实际盈亏保持不变。尚未核对完成的组合单列，不混入已完成总收益。']
report_path=root/'docs'/f'{prefix}-report.md' if len(sys.argv)>1 else root/'docs/ALL_LIVE_EXIT_COMPARISON_20260922.md'
report_path.write_text('\n'.join(lines)+'\n',encoding='utf-8')
print(json.dumps(summary,ensure_ascii=False,indent=2,default=str))
print('TP_ROWS')
for r in tp:print(r['time'],r['category'],r['winners'],money(r['actual_pnl']),money(r['hold_tp_pnl']),money(r['difference']))
