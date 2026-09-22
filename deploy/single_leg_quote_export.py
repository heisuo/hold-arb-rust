"""Read historical BBO from local collector snapshots and Japan active DB."""
import json,sqlite3,subprocess,sys,shlex
from pathlib import Path
root=Path(__file__).resolve().parents[1]
base=Path('E:/quant_research/poly采集/refresh_20260922_145826/unpacked')
query_code=r'''
def extract(db,windows):
 db.row_factory=sqlite3.Row
 out={}
 for w in windows:
  slug=f'btc-updown-5m-{w}'
  streams={}
  for v in ['predict','poly']:
   for outcome in ['YES','NO']:
    streams[v+'_'+outcome]=[list(r) for r in db.execute('SELECT recv_ts_ns,source_ts_ms,bid_price,bid_size,ask_price,ask_size,connection_id,id FROM quotes WHERE venue=? AND slug=? AND outcome=? ORDER BY recv_ts_ns,id',(v,slug,outcome))]
  events=[dict(r) for r in db.execute('SELECT recv_ts_ns,venue,kind,detail FROM events WHERE slug=? ORDER BY recv_ts_ns',(slug,))]
  out[str(w)]={'streams':streams,'events':events}
 return out
'''
scope={'sqlite3':sqlite3};exec(query_code,scope)
data={};sources={}
for path,windows in [(base/'quotes-1790009400-1790027100-6a57f788.sealed.sqlite',[1790009700,1790013900,1790022000,1790026500]),
                     (base/'active-snapshot.sqlite',[1790058000])]:
 with sqlite3.connect(path.as_uri()+'?mode=ro&immutable=1',uri=True) as db:
  data.update(scope['extract'](db,windows))
 for w in windows:sources[str(w)]=str(path)
remote='import sqlite3,json\n'+query_code+"\ndb=sqlite3.connect('file:/var/lib/prediction-bbo/active.sqlite?mode=ro',uri=True)\nprint(json.dumps(extract(db,[1790069400,1790077500])))\ndb.close()\n"
r=subprocess.run([sys.executable,r'C:\heisuo\project\AI_design\prediction-bbo\admin_remote.py','run','/opt/prediction-bbo/.venv/bin/python -c '+shlex.quote(remote)],capture_output=True,text=True,encoding='utf-8')
if r.returncode:raise SystemExit(r.stderr)
data.update(json.loads(r.stdout))
for w in [1790069400,1790077500]:sources[str(w)]='Japan active.sqlite read-only export'
dest=root/'docs/single-leg-quote-history-20260922.json'
dest.write_text(json.dumps({'sources':sources,'row_columns':['recv_ns','source_ms','bid','bid_size','ask','ask_size','connection','id'],'windows':data},ensure_ascii=False),encoding='utf-8')
print(json.dumps({'path':str(dest),'bytes':dest.stat().st_size,'rows':{w:{k:len(s) for k,s in d['streams'].items()} for w,d in data.items()}},ensure_ascii=False))
