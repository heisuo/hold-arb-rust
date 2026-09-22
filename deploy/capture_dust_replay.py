"""Copy a read-only WAL/metadata snapshot to ignored local run/ for offline replay."""
import base64
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
code = r'''
import base64,hashlib,json,pathlib
root=pathlib.Path('/var/lib/hold-arb')
data=(root/'live/intent.wal').read_bytes();o=0;windows=set()
while o+36<=len(data):
 n=int.from_bytes(data[o:o+4],'little');end=o+36+n
 if end>len(data):break
 raw=data[o+36:end]
 assert hashlib.sha256(raw).digest()==data[o+4:o+36]
 r=json.loads(raw)
 if r['kind']=='durable_intent':windows.add(r['body']['intent']['key']['window'])
 if r['kind']=='claimed_intent':windows.add(r['body']['key']['window'])
 o=end
files={'live/intent.wal':base64.b64encode(data[:o]).decode()}
for w in windows:
 for v in ['predict','poly']:
  for rel in [f'markets/{v}-{w}.json',f'live/resolutions/{v}-{w}.json']:
   p=root/rel
   if p.exists():files[rel]=base64.b64encode(p.read_bytes()).decode()
print(json.dumps({'config':pathlib.Path('/etc/hold-arb/config.toml').read_text(),'files':files}))
'''
result = subprocess.run([sys.executable, str(ROOT/'deploy/ireland_remote.py'), 'exec',
                         'sudo -n python3 -c '+shlex.quote(code)], capture_output=True, encoding='utf-8',
                        env={**os.environ, 'PYTHONIOENCODING': 'utf-8'})
if result.returncode:
    raise RuntimeError('Read-only snapshot failed; raw output withheld')
data = json.loads(result.stdout)
dest = ROOT/'run/dust-replay'
dest.mkdir(parents=True, exist_ok=True)
for name, content in data['files'].items():
    path = dest/name
    assert path.resolve().is_relative_to(dest.resolve())
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(base64.b64decode(content))
text = re.sub(r'(?m)^data_dir\s*=.*$', 'data_dir = "/mnt/e/quant_research/hold_arb_rust/run/dust-replay"', data['config'])
text = re.sub(r'(?m)^ipc_dir\s*=.*$', 'ipc_dir = "/mnt/e/quant_research/hold_arb_rust/run/dust-replay/ipc"', text)
(dest/'config.toml').write_text(text, encoding='utf-8')
print(json.dumps({'local_snapshot':str(dest),'files':len(data['files']),'remote_writes':0,'orders_submitted':0}))
