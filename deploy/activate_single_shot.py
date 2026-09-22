"""Coordinated SHADOW-only upgrade of the producer and consumer IPC schema."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import time

from single_tier_profile import configure

stage = Path('/home/ubuntu/hold-arb-stage')
config = Path('/etc/hold-arb/config.toml')
original = config.read_text()
updated = configure(original)  # Refuses live mode before stopping anything.
names = ['marketd', 'arbd', 'recond', 'notifyd', 'preflight', 'replay',
         'authcheck', 'accountcheck', 'privatecheck', 'recoverycheck']
services = ['notifyd', 'arbd', 'recond', 'marketd']
backup = Path('/var/backups/hold-arb') / ('single-shot-' + str(time.time_ns()))
backup.mkdir(mode=0o700, parents=True)
shutil.copy2(config, backup / 'config.toml')
for name in names:
    shutil.copy2(Path('/opt/hold-arb') / name, backup / name)


def command(*args):
    return subprocess.check_output(args, text=True).strip()


def replace(source, target):
    pending = target.with_suffix('.next')
    shutil.copy2(source, pending)
    os.chmod(pending, 0o755)
    pending.replace(target)


def start():
    command('systemctl', 'start', 'marketd')
    # Wait for both new rings rather than starting a new reader on the old schema.
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if all(Path('/dev/shm/hold-arb', name + '.ring').stat().st_mtime > stopped
               for name in ['predict', 'poly']):
            break
        time.sleep(.2)
    else:
        raise RuntimeError('fresh rings not published')
    command('systemctl', 'start', 'arbd', 'recond', 'notifyd')


command('systemctl', 'stop', *services)
stopped = time.time()
try:
    for name in names:
        replace(stage / 'target/release' / name, Path('/opt/hold-arb') / name)
    config.write_text(updated)
    start()
    time.sleep(3)
    for service in services:
        assert command('systemctl', 'is-active', service) == 'active', service
except Exception:
    command('systemctl', 'stop', *services)
    stopped = time.time()
    shutil.copy2(backup / 'config.toml', config)
    for name in names:
        replace(backup / name, Path('/opt/hold-arb') / name)
    start()
    raise
print(json.dumps({'backup': str(backup), 'mode': 'shadow', 'profile_version': 3,
                  'coordinated_ipc_upgrade': True, 'orders_submitted': 0}))
