"""Install repaired trader + notifier while keeping trading stopped and WAL intact."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import time

def cmd(*args):
    return subprocess.check_output(args, text=True).strip()

def digest(p):
    return hashlib.sha256(p.read_bytes()).hexdigest()

def stopped():
    assert cmd('systemctl', 'show', 'arbd', '-p', 'MainPID', '--value') == '0'
    assert cmd('systemctl', 'show', 'arbd', '-p', 'ActiveState', '--value') == 'inactive'

def install(source, target):
    pending = target.with_suffix('.emergency-next')
    shutil.copy2(source, pending)
    os.chown(pending, 0, 0)
    os.chmod(pending, 0o755)
    pending.replace(target)

stopped()
stage = Path('/home/ubuntu/hold-arb-stage/emergency-fix')
names = ['arbd', 'notifyd', 'replaycheck']
manifest = json.loads((stage/'manifest.json').read_text())
assert set(manifest) == set(names)
for name in names:
    assert digest(stage/name) == manifest[name]
paths = [Path('/etc/hold-arb/config.toml'), Path('/var/lib/hold-arb/live/intent.wal')]
before = {str(p): digest(p) for p in paths}
pids = {s: cmd('systemctl', 'show', s, '-p', 'MainPID', '--value') for s in ['marketd', 'recond']}
backup = Path('/var/backups/hold-arb')/('emergency-fix-'+str(time.time_ns()))
backup.mkdir(mode=0o700, parents=True)
for p in paths:
    shutil.copy2(p, backup/p.name)
old = []
for name in names:
    target = Path('/opt/hold-arb')/name
    if target.exists():
        shutil.copy2(target, backup/name)
        old.append(name)
try:
    for name in names:
        stopped()
        install(stage/name, Path('/opt/hold-arb')/name)
    assert before == {str(p): digest(p) for p in paths}
    assert pids == {s: cmd('systemctl', 'show', s, '-p', 'MainPID', '--value') for s in pids}
    assert all(digest(Path('/opt/hold-arb')/name) == manifest[name] for name in names)
    # Notification-only service; never invoke start/restart on the trading service.
    subprocess.check_call(['systemctl', 'restart', 'notifyd'])
    stopped()
    assert cmd('systemctl', 'is-active', 'notifyd') == 'active'
    assert before == {str(p): digest(p) for p in paths}
except Exception:
    stopped()
    for name in old:
        install(backup/name, Path('/opt/hold-arb')/name)
    subprocess.check_call(['systemctl', 'restart', 'notifyd'])
    raise
print(json.dumps({'backup': str(backup), 'preserved': before, 'binary_sha256': manifest,
    'arbd_state': 'inactive', 'other_pids': pids, 'notifier_restarted': True,
    'orders_submitted': 0, 'trading_service_started': False}))
