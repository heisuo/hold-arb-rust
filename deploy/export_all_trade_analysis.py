"""Read-only, credential-free snapshot of live accounting and attributed fills."""
import json
import shlex
import subprocess
import sys
from pathlib import Path

root = Path(__file__).resolve().parents[1]
code = r'''
import hashlib,json,pathlib,time
d=pathlib.Path('/var/lib/hold-arb/live')
data=(d/'intent.wal').read_bytes(); offset=0; rows=[]
while offset+36<=len(data):
 n=int.from_bytes(data[offset:offset+4],'little'); end=offset+36+n
 if end>len(data):break
 raw=data[offset+36:end]
 assert hashlib.sha256(raw).digest()==data[offset+4:offset+36]
 r=json.loads(raw);offset=end
 if r['kind']=='durable_intent':
  r['body']={'intent':r['body']['intent'],'orders':[{'hash':o['hash'],'venue':o['venue']} if o else None for o in r['body']['orders']]}
 elif r['kind']!='verified_fact':continue
 rows.append(r)
def load(p):return json.loads(p.read_text())
print(json.dumps({'snapshot_utc_ns':time.time_ns(),'wal_sha256':hashlib.sha256(data).hexdigest(),
 'partial_tail_bytes':len(data)-offset,'records':rows,
 'pairs':{p.name:load(p) for p in d.glob('pairs/*.json')},
 'resolutions':{p.name:load(p) for p in d.glob('resolutions/*.json')},
 'health':load(d/'arbd.health.json')}))
'''
r = subprocess.run([sys.executable, str(root/'deploy/ireland_remote.py'), 'exec',
                    'sudo -n python3 -c '+shlex.quote(code)], capture_output=True, text=True, encoding='utf-8')
if r.returncode:
    raise SystemExit(r.stderr)
report=json.loads(r.stdout)
out=Path(sys.argv[1]) if len(sys.argv)>1 else root/'docs/all-live-trades-20260922-snapshot.json'
out.write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding='utf-8')
print(json.dumps({'path':str(out),'pairs':len(report['pairs']),'records':len(report['records']),
                  'resolutions':len(report['resolutions']),'snapshot_utc_ns':report['snapshot_utc_ns'],
                  'partial_tail_bytes':report['partial_tail_bytes']}))
