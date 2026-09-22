"""Install settlement-only with single-leg emergency exits; operator starts services."""
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import time
import tomllib


def state(unit, prop):
    return subprocess.check_output(['systemctl', 'show', unit, '-p', prop, '--value'], text=True).strip()


def stopped():
    assert state('arbd', 'MainPID') == '0', 'Stop arbd before installing'
    assert state('arbd', 'ActiveState') == 'inactive', 'arbd must be inactive'


def digest(p):
    return hashlib.sha256(p.read_bytes()).hexdigest()


def replace(source, target, mode, uid, gid):
    pending = target.with_name(target.name + '.emergency-settlement-next')
    shutil.copy2(source, pending)
    os.chown(pending, uid, gid)
    os.chmod(pending, mode)
    pending.replace(target)


assert os.geteuid() == 0
stopped()
stage = Path(__file__).resolve().parent
assert stage == Path('/home/ubuntu/hold-arb-stage/entry-retry')
manifest = json.loads((stage / 'manifest.json').read_text())
names = ['accountcheck', 'arbd', 'authcheck', 'cashreplaycheck', 'connectioninspect', 'maintenancecheck', 'marketd', 'monitord', 'notifyd', 'orderinspect', 'preflight', 'privatecheck', 'recond', 'recoverycheck', 'replay', 'replaycheck', 'reportpreview', 'sendpoolcheck']
assert set(manifest) == set(names)
assert all(digest(stage / n) == manifest[n] for n in names)
config = Path('/etc/hold-arb/config.toml')
text = config.read_text()
old = tomllib.loads(text)
assert old['strategy']['single_shot_exit'] is True
match = re.search(r'(?ms)^\[strategy\]\s*\n(.*?)(?=^\[|\Z)', text)
assert match
section = match.group(1)
version = old['strategy']['version'] + 1
for key, value in [('version', str(version)), ('settlement_only', 'true'), ('retry_missing_entry', 'false')]:
    section = re.sub(r'(?m)^' + key + r'\s*=.*\n?', '', section)
    section = key + ' = ' + value + '\n' + section
new_text = text[:match.start(1)] + section + text[match.end(1):]
new = tomllib.loads(new_text)
expected = json.loads(json.dumps(old))
expected['strategy'].update(version=version, settlement_only=True, retry_missing_entry=False)
assert new == expected
backup = Path('/var/backups/hold-arb') / ('emergency-settlement-' + str(time.time_ns()))
backup.mkdir(parents=True, mode=0o700)
cfg_stat = config.stat()
shutil.copy2(config, backup / 'config.toml')
wal = Path('/var/lib/hold-arb/live/intent.wal')
wal_hash = digest(wal)
shutil.copy2(wal, backup / 'intent.wal')
# Monitoring and notifications are deployed independently; preserve their fixes.
install_names = [n for n in names if n not in ('monitord', 'notifyd')]
existing = {n for n in install_names if (Path('/opt/hold-arb') / n).exists()}
for n in existing:
    shutil.copy2(Path('/opt/hold-arb') / n, backup / n)
pids = {u: state(u, 'MainPID') for u in ['marketd', 'recond', 'monitord', 'notifyd']}
candidate = backup / 'config.next.toml'
candidate.write_text(new_text)
try:
    for n in install_names:
        stopped()
        replace(stage / n, Path('/opt/hold-arb') / n, 0o755, 0, 0)
    replace(candidate, config, cfg_stat.st_mode & 0o777, cfg_stat.st_uid, cfg_stat.st_gid)
    assert digest(wal) == wal_hash
    assert all(digest(Path('/opt/hold-arb') / n) == manifest[n] for n in install_names)
    assert pids == {u: state(u, 'MainPID') for u in pids}
    stopped()
except Exception:
    stopped()
    for n in existing:
        replace(backup / n, Path('/opt/hold-arb') / n, 0o755, 0, 0)
    for n in set(install_names) - existing:
        (Path('/opt/hold-arb') / n).unlink(missing_ok=True)
    replace(backup / 'config.toml', config, cfg_stat.st_mode & 0o777, cfg_stat.st_uid, cfg_stat.st_gid)
    raise
print(json.dumps({'backup': str(backup), 'version': version, 'arbd_started': False,
                  'orders_submitted': 0, 'settlement_only': True, 'retry_missing_entry': False, 'other_pids': pids, 'binary_sha256': manifest}))
