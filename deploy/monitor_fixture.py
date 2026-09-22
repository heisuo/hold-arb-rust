"""Fetch a sanitized, read-only monitor regression fixture; no request payloads."""
from pathlib import Path
import hashlib,json,os,shlex,subprocess,sys
ROOT=Path(__file__).resolve().parents[1]
code=r'''
import pathlib,json,hashlib
b=pathlib.Path('/var/lib/hold-arb');raw=(b/'live/intent.wal').read_bytes();records=[];offset=0
while offset+36<=len(raw):
 n=int.from_bytes(raw[offset:offset+4],'little');end=offset+36+n
 if end>len(raw):break
 data=raw[offset+36:end];assert hashlib.sha256(data).digest()==raw[offset+4:offset+36]
 r=json.loads(data);offset=end
 if r['kind']=='durable_intent':
  z=r['body'];r['body']={'intent':z['intent'],'orders':[{'hash':o['hash']} if o else None for o in z['orders']]};records.append(r)
 elif r['kind']=='verified_fact':records.append(r)
files={str(p.relative_to(b)):json.loads(p.read_text()) for p in (b/'live/pairs').glob('*.json')}
for name in ['live/balances.json','live/arbd.health.json']:files[name]=json.loads((b/name).read_text())
print(json.dumps({'records':records,'files':files}))
'''
r=subprocess.run([sys.executable,str(ROOT/'deploy/ireland_remote.py'),'exec','sudo -n python3 -c '+shlex.quote(code)],capture_output=True,text=True,encoding='utf-8',check=True)
data=json.loads(r.stdout);dest=ROOT/'run/monitor-fixture';(dest/'live').mkdir(parents=True,exist_ok=True)
with (dest/'live/intent.wal').open('wb') as f:
 for record in data['records']:
  b=json.dumps(record).encode();f.write(len(b).to_bytes(4,'little')+hashlib.sha256(b).digest()+b)
for name,value in data['files'].items():
 p=dest/name;p.parent.mkdir(parents=True,exist_ok=True);p.write_text(json.dumps(value),encoding='utf-8')
print(json.dumps({'path':str(dest),'records':len(data['records']),'pairs':len(data['files'])-2}))
