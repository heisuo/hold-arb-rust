"""Replace only stopped trader/diagnostics; preserve config, WAL and running services."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import time

def cmd(*args):
    return subprocess.check_output(args,text=True).strip()
def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest() if path.exists() else None
def install(source,target):
    pending=target.with_suffix('.http-owner-next')
    shutil.copy2(source,pending)
    os.chown(pending,0,0)
    os.chmod(pending,0o755)
    pending.replace(target)

# is-active returns 3 for inactive; use show for a successful stopped guard.
def stopped():
    assert cmd('systemctl','show','arbd','-p','MainPID','--value')=='0'
    assert cmd('systemctl','show','arbd','-p','ActiveState','--value')=='inactive'

stopped()
stage=Path('/home/ubuntu/hold-arb-stage/http-owner-fix')
names=['arbd','maintenancecheck','sendpoolcheck']
manifest=json.loads((stage/'manifest.json').read_text())
assert set(manifest)==set(names)
for n in names:assert digest(stage/n)==manifest[n]
config=Path('/etc/hold-arb/config.toml');wal=Path('/var/lib/hold-arb/live/intent.wal')
before={'config_sha256':digest(config),'wal_sha256':digest(wal)}
others={n:cmd('systemctl','show',n,'-p','MainPID','--value') for n in ['marketd','recond','notifyd']}
backup=Path('/var/backups/hold-arb')/('http-owner-'+str(time.time_ns()))
backup.mkdir(mode=0o700,parents=True)
shutil.copy2(config,backup/'config.toml')
if wal.exists():shutil.copy2(wal,backup/'intent.wal')
old=[]
for n in names:
    target=Path('/opt/hold-arb')/n
    if target.exists():shutil.copy2(target,backup/n);old.append(n)
try:
    for n in names:
        stopped()
        install(stage/n,Path('/opt/hold-arb')/n)
    stopped()
    assert before=={'config_sha256':digest(config),'wal_sha256':digest(wal)}
    assert others=={n:cmd('systemctl','show',n,'-p','MainPID','--value') for n in others}
    assert all(digest(Path('/opt/hold-arb')/n)==manifest[n] for n in names)
except Exception:
    # No restart on rollback, and no deletion of production state.
    stopped()
    for n in old:install(backup/n,Path('/opt/hold-arb')/n)
    raise
print(json.dumps({'backup':str(backup),'arbd_state':'inactive','other_pids':others,'preserved':before,'binary_sha256':manifest,'orders_submitted':0,'services_started':0}))
