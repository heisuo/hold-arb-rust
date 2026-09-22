"""Deploy only monitor infrastructure, using the existing pinned SSH jump.

No restart/stop of any trading or market-data service. Credentials are generated
locally and uploaded by SFTP, never printed or placed in command arguments.
"""
from pathlib import Path
import gzip, hashlib, io, json, secrets, shlex, sys

ROOT=Path(__file__).resolve().parents[1]
base=Path(__file__).with_name('ireland_remote.py')
ns={'__name__':'monitor_remote','__file__':str(base)}
exec(compile(base.read_text().split('\ntry:\n',1)[0],str(base),'exec'),ns)
remote=ns['remote'];jump=ns['jump'];run=ns['run']
try:
    channel=jump.get_transport().open_channel('direct-tcpip',('185.18.221.148',22),('127.0.0.1',0),timeout=20)
    remote.connect('185.18.221.148',username='ubuntu',key_filename=str(Path.home()/'.ssh/lnvps_ed25519'),sock=channel,timeout=20,auth_timeout=20,banner_timeout=20,look_for_keys=False,allow_agent=False)
    stage='/home/ubuntu/holdarb-monitor-stage'
    run('install -d -m 700 '+stage)
    mode=sys.argv[1]
    if mode=='prepare':
        access=ROOT/'monitor-access.local.json'
        if not access.exists():
            access.write_text(json.dumps({'url':'http://185.18.221.148','username':'monitor','password':secrets.token_urlsafe(21)},indent=2),encoding='utf-8')
        # Windows ACL: current account and SYSTEM only.
        import subprocess
        subprocess.run(['icacls',str(access),'/inheritance:r','/grant:r',__import__('getpass').getuser()+':F','SYSTEM:F'],check=True,capture_output=True)
        info=json.loads(access.read_text())
        with remote.open_sftp() as sftp:
            for name in ['monitord.service','monitor-nginx.conf','holdarb-web.service','holdarb-cert-renew.service','holdarb-cert-renew.timer']:
                sftp.put(str(ROOT/'deploy'/name),stage+'/'+name)
            sftp.putfo(io.BytesIO(info['password'].encode()),stage+'/password');sftp.chmod(stage+'/password',0o600)
        script='''set -eu
getent passwd holdarb-monitor >/dev/null || useradd --system --no-create-home --shell /usr/sbin/nologin --gid holdarb holdarb-monitor
install -d -m 750 -o root -g www-data /etc/holdarb-web
install -d -m 755 /var/lib/holdarb-acme /var/log/holdarb-web
# Only the monitor identity can additionally read the append-only WAL.
setfacl -m u:holdarb-monitor:r /var/lib/hold-arb/live/intent.wal
python3 - <<'PY'
import pathlib,subprocess
p=pathlib.Path('/home/ubuntu/holdarb-monitor-stage/password')
hashed=subprocess.check_output(['openssl','passwd','-6','-stdin'],input=p.read_bytes()+b'\\n').strip()
out=pathlib.Path('/etc/holdarb-web/htpasswd');out.write_bytes(b'monitor:'+hashed+b'\\n');p.unlink()
PY
chown root:www-data /etc/holdarb-web/htpasswd
chmod 640 /etc/holdarb-web/htpasswd
install -m 644 /home/ubuntu/holdarb-monitor-stage/monitord.service /etc/systemd/system/monitord.service
install -m 644 /home/ubuntu/holdarb-monitor-stage/holdarb-web.service /etc/systemd/system/holdarb-web.service
install -m 644 /home/ubuntu/holdarb-monitor-stage/holdarb-cert-renew.service /etc/systemd/system/holdarb-cert-renew.service
install -m 644 /home/ubuntu/holdarb-monitor-stage/holdarb-cert-renew.timer /etc/systemd/system/holdarb-cert-renew.timer
# apt-installed nginx is new in this deployment. Free ports for the isolated web unit.
systemctl disable --now nginx
install -m 644 /home/ubuntu/holdarb-monitor-stage/monitor-nginx.conf /etc/holdarb-web/nginx.conf
systemctl daemon-reload
'''
        run('sudo -n bash -c '+shlex.quote(script))
        print('Monitor infrastructure prepared; trading services untouched; login saved locally.')
    elif mode=='reload-web':
        with remote.open_sftp() as sftp:
            sftp.put(str(ROOT/'deploy/monitor-nginx.conf'),stage+'/monitor-nginx.conf')
        script='''set -eu
cp -p /etc/holdarb-web/nginx.conf /etc/holdarb-web/nginx.conf.before-http
install -m 644 /home/ubuntu/holdarb-monitor-stage/monitor-nginx.conf /etc/holdarb-web/nginx.conf
if ! /usr/sbin/nginx -t -c /etc/holdarb-web/nginx.conf; then
    cp -p /etc/holdarb-web/nginx.conf.before-http /etc/holdarb-web/nginx.conf
    exit 1
fi
systemctl reload holdarb-web
'''
        run('sudo -n bash -c '+shlex.quote(script))
        print('Web configuration reloaded only.')
    elif mode=='certificate':
        # Port 80 is unused until issuance completes. Subsequent renewals use nginx webroot.
        run('sudo -n /opt/holdarb-certbot/bin/certbot certonly --standalone --non-interactive --agree-tos --register-unsafely-without-email --preferred-profile shortlived --ip-address 185.18.221.148',timeout=180)
    elif mode=='install':
        path=ROOT/'target/release/monitord';digest=hashlib.sha256(path.read_bytes()).hexdigest()
        with remote.open_sftp() as sftp:sftp.putfo(io.BytesIO(gzip.compress(path.read_bytes(),compresslevel=1)),stage+'/monitord.gz')
        run('gzip -dc '+stage+'/monitord.gz > '+stage+'/monitord')
        code="import hashlib,pathlib;assert hashlib.sha256(pathlib.Path('"+stage+"/monitord').read_bytes()).hexdigest()=='"+digest+"'"
        run('python3 -c '+shlex.quote(code))
        run('sudo -n install -m 755 -o root -g root '+stage+'/monitord /opt/hold-arb/monitord.new')
        run('sudo -n mv -f /opt/hold-arb/monitord.new /opt/hold-arb/monitord')
        run('sudo -n systemctl enable --now monitord holdarb-web holdarb-cert-renew.timer')
        run('sudo -n systemctl restart monitord')
        # Explicit renewal configuration: use webroot so HTTPS never stops during renewal.
        code="""from pathlib import Path
p=Path('/etc/letsencrypt/renewal/185.18.221.148.conf')
s=p.read_text().replace('authenticator = standalone','authenticator = webroot')
if 'webroot_path =' not in s:s=s.replace('[renewalparams]','[renewalparams]\\nwebroot_path = /var/lib/holdarb-acme,')
p.write_text(s)
"""
        run('sudo -n python3 -c '+shlex.quote(code))
        print(json.dumps({'monitord_sha256':digest,'url':'http://185.18.221.148','login_file':str(ROOT/'monitor-access.local.json')}))
    elif mode=='check':
        run('sudo -n systemctl show arbd marketd recond notifyd monitord holdarb-web -p Id -p MainPID -p ActiveState -p MemoryCurrent -p CPUUsageNSec')
        run('sudo -n journalctl -u monitord -u holdarb-web -n 15 --no-pager')
    else:raise RuntimeError('unknown monitor mode')
finally:
    remote.close();jump.close()
