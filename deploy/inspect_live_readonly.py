"""Read-only snapshot via the existing pinned SSH jump; never starts services."""
import subprocess
import sys
import shlex
from pathlib import Path

remote_code = r'''
import collections,hashlib,json,pathlib,subprocess,time,re
b=pathlib.Path('/var/lib/hold-arb'); d=b/'live'; now=time.time()
def read(p):
 try:return json.loads(p.read_text())
 except Exception:return None
health={str(p.relative_to(b)):read(p) for p in list(b.glob('*.health.json'))+list(d.glob('*.health.json'))}
rows=[];p=d/'intent.wal';tail=0
if p.exists():
 data=p.read_bytes();o=0
 while o+36<=len(data):
  n=int.from_bytes(data[o:o+4],'little');end=o+36+n
  if end>len(data):break
  raw=data[o+36:end]
  if hashlib.sha256(raw).digest()!=data[o+4:o+36]:raise RuntimeError('WAL checksum mismatch')
  rows.append(json.loads(raw));o=end
 tail=len(data)-o
counts=collections.Counter(r['kind'] for r in rows)
facts=[{'kind':r['kind'],'utc_ns':r['utc_ns'],'body':r['body']} for r in rows if r['kind']=='verified_fact']
other=[{'kind':r['kind'],'utc_ns':r['utc_ns'],'body':r['body']} for r in rows if r['kind'] not in ['durable_intent','verified_fact']]
prepared=[]
for r in rows:
 if r['kind']=='durable_intent':
  z=r['body'];prepared.append({'utc_ns':r['utc_ns'],'intent':z.get('intent'),'orders':[{'venue':x.get('venue'),'hash':x.get('hash'),'signed_ns':x.get('signed_ns')} if x else None for x in z.get('orders',[])]})
config=pathlib.Path('/etc/hold-arb/config.toml').read_text()
logs=subprocess.check_output(['journalctl','-u','arbd','-u','recond','-u','notifyd','--since','20 minutes ago','-n','80','--no-pager'],text=True)
logs=re.sub(r'(?i)(bearer\s+)[\w.\-]+',r'\1[REDACTED]',logs)
out={'utc':now,'health':health,'config_selected':[l for l in config.splitlines() if re.match(r'^(mode|shares|predict_min_price|entry_sum|tp_bid_sum|enabled|strict_entry_threshold|single_shot_exit|archive_enabled|channel|exit_policy)\s*=',l)],'wal_counts':dict(counts),'wal_partial_tail_bytes':tail,'prepared':prepared[-20:],'facts':facts[-30:],'other':other[-30:],'pairs':{p.name:read(p) for p in d.glob('pairs/*.json')},'balances':read(d/'balances.json'),'logs':logs}
print(json.dumps(out))
'''
result = subprocess.run([sys.executable, str(Path(__file__).with_name('ireland_remote.py')), 'exec', 'sudo -n python3 -c '+shlex.quote(remote_code)], capture_output=True, text=True, encoding='utf-8')
if result.returncode:
    print(result.stderr)
    raise SystemExit(result.returncode)
import json
report=json.loads(result.stdout)
path=Path(__file__).resolve().parents[1]/'docs/live-start-inspection.json'
path.write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding='utf-8')
print(json.dumps(report,ensure_ascii=False,indent=2))
