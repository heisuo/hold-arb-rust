"""Deploy only read-only monitor components; no trading service restarts."""
from pathlib import Path
import gzip, hashlib, io, json, shlex, time

ROOT = Path(__file__).resolve().parents[1]
base = Path(__file__).with_name('ireland_remote.py')
ns = {'__name__': 'monitor_btc_remote', '__file__': str(base)}
exec(compile(base.read_text().split('\ntry:\n', 1)[0], str(base), 'exec'), ns)
remote, jump = ns['remote'], ns['jump']

def run(command):
    _, out, err = remote.exec_command(command, timeout=90)
    text, error = out.read().decode(), err.read().decode()
    if out.channel.recv_exit_status(): raise RuntimeError(error or text)
    return text

try:
    channel = jump.get_transport().open_channel('direct-tcpip', ('185.18.221.148', 22), ('127.0.0.1', 0), timeout=20)
    remote.connect('185.18.221.148', username='ubuntu', key_filename=str(Path.home()/'.ssh/lnvps_ed25519'), sock=channel, timeout=20, auth_timeout=20, banner_timeout=20, look_for_keys=False, allow_agent=False)
    query = 'systemctl show arbd marketd recond notifyd -p Id -p MainPID -p ActiveState -p NRestarts'
    before = run(query)
    stage = '/home/ubuntu/holdarb-monitor-stage/btc'
    run('install -d -m 700 '+stage)
    manifest = {}
    with remote.open_sftp() as sftp:
        for name in ['monitord', 'btcmon']:
            data = (ROOT/'target/release'/name).read_bytes()
            manifest[name] = hashlib.sha256(data).hexdigest()
            sftp.putfo(io.BytesIO(gzip.compress(data, compresslevel=1)), stage+'/'+name+'.gz')
        sftp.put(str(ROOT/'deploy/btcmon.service'), stage+'/btcmon.service')
        # A later operator-run trading upgrade must retain this independent web release.
        for local, name in [('install_entry_retry_stopped.py','install.py'),('install_emergency_settlement_stopped.py','install-emergency-settlement.py')]:
            sftp.put(str(ROOT/'deploy'/local), '/home/ubuntu/hold-arb-stage/entry-retry/'+name)
    for name in manifest:
        run('gzip -dc '+stage+'/'+name+'.gz > '+stage+'/'+name)
        actual = run('sha256sum '+stage+'/'+name).split()[0]
        assert actual == manifest[name]
    backup = '/var/backups/hold-arb/monitor-btc-'+str(time.time_ns())
    script = '''set -eu
getent passwd holdarb-prices >/dev/null || useradd --system --no-create-home --shell /usr/sbin/nologin --gid holdarb holdarb-prices
install -d -m 750 -o holdarb-prices -g holdarb /var/lib/hold-arb/monitor
install -d -m 750 -o root -g holdarb /etc/holdarb-monitor
python3 - <<'PY'
import json,pathlib,os,pwd
source=json.loads(pathlib.Path('/etc/hold-arb/predict.local.json').read_text())
p=pathlib.Path('/etc/holdarb-monitor/predict-api.json')
fd=os.open(p,os.O_WRONLY|os.O_CREAT|os.O_TRUNC,0o600)
with os.fdopen(fd,'w') as f:json.dump({'api_key':source['api_key']},f)
os.chown(p,pwd.getpwnam('holdarb-prices').pw_uid,-1)
os.chmod(p,0o600)
PY
install -d -m 700 BACKUP
cp -p /opt/hold-arb/monitord BACKUP/monitord
if test -e /opt/hold-arb/btcmon; then cp -p /opt/hold-arb/btcmon BACKUP/btcmon; fi
if test -e /etc/systemd/system/btcmon.service; then cp -p /etc/systemd/system/btcmon.service BACKUP/btcmon.service; fi
install -m 755 STAGE/monitord /opt/hold-arb/monitord.next
install -m 755 STAGE/btcmon /opt/hold-arb/btcmon.next
mv /opt/hold-arb/monitord.next /opt/hold-arb/monitord
mv /opt/hold-arb/btcmon.next /opt/hold-arb/btcmon
install -m 644 STAGE/btcmon.service /etc/systemd/system/btcmon.service
systemctl daemon-reload
systemctl enable btcmon
systemctl restart btcmon monitord
systemctl is-active btcmon monitord
'''.replace('BACKUP',backup).replace('STAGE',stage)
    try:
        result = run('sudo -n bash -c '+shlex.quote(script))
    except Exception:
        run('sudo -n cp -p '+backup+'/monitord /opt/hold-arb/monitord.rollback')
        run('sudo -n mv /opt/hold-arb/monitord.rollback /opt/hold-arb/monitord')
        run('sudo -n systemctl restart monitord')
        raise
    after = run(query)
    assert before == after, 'Trading process state changed; investigate'
    report = {'backup':backup,'sha256':manifest,'trading_services_unchanged':True,'services':after,'monitor_result':result}
    (ROOT/'docs/monitor-btc-deployment.json').write_text(json.dumps(report,indent=2),encoding='utf-8')
    print(json.dumps(report))
finally:
    remote.close();jump.close()
