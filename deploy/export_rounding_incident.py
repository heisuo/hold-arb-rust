"""Read-only WAL export, stripping all signed request credentials before saving."""
import json,shlex,subprocess,sys
from pathlib import Path
root=Path(__file__).resolve().parents[1]
code=r'''
import json,hashlib,pathlib
p=pathlib.Path('/var/lib/hold-arb/live/intent.wal');d=p.read_bytes();out=[];o=0
def clean(v):
 if isinstance(v,dict): return {k:clean(x) for k,x in v.items() if k.lower() not in ('signature','api_key','api_secret','jwt','private_key','passphrase')}
 if isinstance(v,list): return [clean(x) for x in v]
 return v
while o+36<=len(d):
 n=int.from_bytes(d[o:o+4],'little');raw=d[o+36:o+36+n];assert hashlib.sha256(raw).digest()==d[o+4:o+36];o+=36+n
 r=json.loads(raw)
 if r['kind']=='durable_intent':
  for order in r['body'].get('orders',[]):
   if order and isinstance(order.get('body'),str): order['body']=json.dumps(clean(json.loads(order['body'])))
 out.append(clean(r))
print(json.dumps(out))
'''
p=subprocess.run([sys.executable,str(root/'deploy/ireland_remote.py'),'exec','sudo -n python3 -c '+shlex.quote(code)],capture_output=True,text=True,encoding='utf-8')
if p.returncode: print(p.stderr);raise SystemExit(p.returncode)
rows=json.loads(p.stdout)
(root/'docs/rounding-wal-sanitized.local.json').write_text(json.dumps(rows,indent=2),encoding='utf-8')
for r in rows:
 if r['utc_ns']>=1790021159000000000 and 'Status' in r['body']: print(json.dumps(r))
