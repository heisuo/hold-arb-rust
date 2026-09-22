"""Stage release artifacts via the existing SSH jump; never installs/starts services."""
from pathlib import Path
import gzip
import hashlib
import io
import json
import sys

ROOT = Path(__file__).resolve().parents[1]
HELPER = Path(r'C:\heisuo\project\AI_design\prediction-bbo\admin_remote.py')
scope = {'__name__': 'stage_jump', '__file__': str(HELPER)}
exec(compile(HELPER.read_text().split('\ntry:\n')[0], str(HELPER), 'exec'), scope)
jump = scope['client']
import paramiko

remote = paramiko.SSHClient()
remote.load_host_keys(str(Path.home() / '.ssh/known_hosts'))
remote.set_missing_host_key_policy(paramiko.RejectPolicy())


def command(text):
    _, out, err = remote.exec_command(text, timeout=90)
    value, error = out.read().decode(), err.read().decode()
    if out.channel.recv_exit_status():
        raise RuntimeError(error)
    return value


try:
    channel = jump.get_transport().open_channel('direct-tcpip', ('185.18.221.148', 22), ('127.0.0.1', 0), timeout=20)
    remote.connect('185.18.221.148', username='ubuntu', key_filename=str(Path.home() / '.ssh/lnvps_ed25519'),
                   sock=channel, timeout=20, auth_timeout=20, banner_timeout=20, look_for_keys=False, allow_agent=False)
    query = 'systemctl show arbd marketd recond monitord -p Id -p MainPID -p ActiveState -p NRestarts'
    before = command(query)
    stage = '/home/ubuntu/hold-arb-stage/dust-settlement'
    command('install -d -m 700 ' + stage)
    manifest = {}
    with remote.open_sftp() as sftp:
        for name in ['accountcheck', 'arbd', 'authcheck', 'cashreplaycheck', 'connectioninspect', 'maintenancecheck', 'marketd', 'monitord', 'notifyd', 'orderinspect', 'preflight', 'privatecheck', 'recond', 'recoverycheck', 'replay', 'replaycheck', 'reportpreview', 'sendpoolcheck']:
            data = (ROOT / 'target/release' / name).read_bytes()
            manifest[name] = hashlib.sha256(data).hexdigest()
            sftp.putfo(io.BytesIO(gzip.compress(data, compresslevel=1)), stage + '/' + name + '.gz')
        with sftp.open(stage + '/manifest.json', 'w') as f:
            f.write(json.dumps(manifest))
        sftp.put(str(ROOT / 'deploy/install_dust_settlement_stopped.py'), stage + '/install.py')
    for name in manifest:
        command('gzip -dc ' + stage + '/' + name + '.gz > ' + stage + '/' + name)
    hashes = command('sha256sum ' + ' '.join(stage + '/' + name for name in manifest))
    found = {Path(line.split()[1]).name: line.split()[0] for line in hashes.splitlines()}
    assert found == manifest
    after = command(query)
    assert before == after, 'Service state changed during staging; investigate separately'
    report = {'stage': stage, 'sha256': manifest, 'services': after,
              'services_unchanged': True, 'installed': False, 'trading_started': False}
    (ROOT / 'docs/dust-settlement-staged.json').write_text(json.dumps(report, indent=2), encoding='utf-8')
    print(json.dumps(report))
finally:
    remote.close()
    jump.close()
