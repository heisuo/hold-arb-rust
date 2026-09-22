"""One-shot guarded maintenance stop; does not stop while any pair is unfinished."""
import json
import shlex
import subprocess
import sys
from pathlib import Path

remote_code = r'''
import json,pathlib,subprocess,time
d=pathlib.Path('/var/lib/hold-arb/live')
def replay():
 return json.loads(subprocess.check_output(['sudo','-n','-u','holdarb-trade','/opt/hold-arb/replaycheck','/etc/hold-arb/config.toml'],text=True))
def clear(r):
 return not r['unresolved_orders'] and all(a['completed'] and not a['integrity_error'] for a in r['accounts'])
before=replay()
if not clear(before):
 print(json.dumps({'stopped':False,'unresolved_orders':before['unresolved_orders'],'unfinished':[a['key'] for a in before['accounts'] if not a['completed']]}))
 raise SystemExit(0)
first=json.loads((d/'arbd.health.json').read_text())
time.sleep(4)
second=json.loads((d/'arbd.health.json').read_text())
wal=d/'intent.wal'
size=wal.stat().st_size
verified=replay()
if (not clear(verified) or size!=wal.stat().st_size or first['pid']!=second['pid']
 or first['detail']['signals']!=second['detail']['signals'] or second['detail']['unresolved_orders']
 or time.time_ns()-second['utc_ns']>8_000_000_000):
 print(json.dumps({'stopped':False,'reason':'state changed or not fully accounted'}))
 raise SystemExit(0)
subprocess.run(['systemctl','stop','arbd'],check=True)
after=replay()
if not clear(after):
 # An entry raced the final check: restore the unchanged old worker to
 # finish its orders. Never install a replacement over this condition.
 subprocess.run(['systemctl','start','arbd'],check=True)
 print(json.dumps({'stopped':False,'reason':'new activity raced stop; old worker restored','after':after}))
else:
 print(json.dumps({'stopped':True,'utc_ns':time.time_ns(),'before':verified,'after':after}))
'''
result = subprocess.run([sys.executable, str(Path(__file__).with_name('ireland_remote.py')), 'exec',
                         'sudo -n python3 -c '+shlex.quote(remote_code)],
                        capture_output=True, text=True, encoding='utf-8')
if result.returncode:
    print(result.stderr)
    raise SystemExit(result.returncode)
report=json.loads(result.stdout)
(Path(__file__).resolve().parents[1]/'docs/tp-floor-guarded-stop.json').write_text(json.dumps(report,indent=2),encoding='utf-8')
print(json.dumps(report))
