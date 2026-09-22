"""Backed-up SHADOW rollout with priority weights; no orders or test messages."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import time

stage=Path('/home/ubuntu/hold-arb-stage')
config=Path('/etc/hold-arb/config.toml')
assert 'mode = "shadow"' in config.read_text()
services=['notifyd','arbd','recond','marketd']
names=['marketd','arbd','recond','notifyd','preflight','replay','authcheck','accountcheck','privatecheck','recoverycheck']
backup=Path('/var/backups/hold-arb')/('runtime-'+str(time.time_ns()))
backup.mkdir(parents=True,mode=0o700)
shutil.copy2(config,backup/'config.toml')
for n in names: shutil.copy2(Path('/opt/hold-arb')/n,backup/n)
drops={}
for name in services:
    p=Path('/etc/systemd/system')/(name+'.service.d')/'20-latency.conf'
    drops[name]=p.read_bytes() if p.exists() else None
    if p.exists(): shutil.copy2(p,backup/(name+'-latency.conf'))

def run(*args): return subprocess.check_output(args,text=True).strip()
def install(source,target):
    next=target.with_suffix('.next')
    shutil.copy2(source,next)
    os.chmod(next,0o755)
    next.replace(target)

# Shared read budget is not reset on service restarts.
budget=Path('/dev/shm/hold-arb/predict-rest-read-budget.v1')
if not budget.exists():
    with budget.open('xb') as f: f.truncate(4096)
os.chmod(budget,0o660)
shutil.chown(budget,user='root',group='holdarb')
run('systemctl','stop',*services)
try:
    for n in names: install(stage/'target/release'/n,Path('/opt/hold-arb')/n)
    for name in services:
        p=Path('/etc/systemd/system')/(name+'.service.d')/'20-latency.conf'
        p.parent.mkdir(parents=True,exist_ok=True)
        weight=1000 if name in ['arbd','marketd'] else 10
        p.write_text(f'[Service]\nCPUWeight={weight}\nIOWeight={weight}\n')
    run('systemctl','daemon-reload')
    run('systemctl','start','marketd','arbd','recond','notifyd')
    time.sleep(4)
    for name in services: assert run('systemctl','is-active',name)=='active'
except Exception:
    run('systemctl','stop',*services)
    for n in names: install(backup/n,Path('/opt/hold-arb')/n)
    for name,value in drops.items():
        p=Path('/etc/systemd/system')/(name+'.service.d')/'20-latency.conf'
        if value is None: p.unlink(missing_ok=True)
        else: p.write_bytes(value)
    run('systemctl','daemon-reload')
    run('systemctl','start','marketd','arbd','recond','notifyd')
    raise
print(json.dumps({'backup':str(backup),'mode':'shadow','test_pushes':0,'orders_submitted':0,'priority_weights':{'marketd/arbd':1000,'recond/notifyd':10}}))
