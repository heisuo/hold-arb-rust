"""Deploy a destination-restricted notification-only SSH tunnel; leave Japan collector untouched."""
from pathlib import Path
import json
import shlex

root=Path(__file__).resolve().parents[1]
helper=root/'deploy/ireland_remote.py'
s={'__name__':'pushplus_tunnel','__file__':str(helper)}
exec(compile(helper.read_text(encoding='utf-8').split('\ntry:\n')[0],str(helper),'exec'),s)
jump,remote=s['jump'],s['remote']
def command(client,cmd):
    _,o,e=client.exec_command(cmd,timeout=30)
    out=o.read().decode(); err=e.read().decode()
    if o.channel.recv_exit_status(): raise RuntimeError('deployment command failed: '+err[:300])
    return out
def put(client,path,body,mode=0o600):
    with client.open_sftp() as f:
        with f.open(path,'w') as out:
            out.chmod(mode);out.write(body)
try:
    sock=jump.get_transport().open_channel('direct-tcpip',('185.18.221.148',22),('127.0.0.1',0),timeout=20)
    remote.connect('185.18.221.148',username='ubuntu',key_filename=str(Path.home()/'.ssh/lnvps_ed25519'),sock=sock,timeout=20,look_for_keys=False,allow_agent=False)
    before=command(jump,'systemctl show prediction-bbo.service -p MainPID -p NRestarts -p ActiveState')
    command(remote,"sudo -n bash -c 'test -e /etc/hold-arb/pushplus-tunnel.key || ssh-keygen -q -t ed25519 -N \"\" -C hold-arb-pushplus-only -f /etc/hold-arb/pushplus-tunnel.key; chown holdarb-notify:holdarb /etc/hold-arb/pushplus-tunnel.key; chmod 600 /etc/hold-arb/pushplus-tunnel.key'")
    public=command(remote,'sudo -n cat /etc/hold-arb/pushplus-tunnel.key.pub').strip()
    assert public.startswith('ssh-ed25519 ') and '\n' not in public
    command(jump,'id holdarb-push >/dev/null 2>&1 || useradd --create-home --shell /usr/sbin/nologin holdarb-push')
    command(jump,'install -d -m 700 -o holdarb-push -g holdarb-push /home/holdarb-push/.ssh')
    put(jump,'/home/holdarb-push/.ssh/authorized_keys','command="/bin/false",restrict,port-forwarding,permitopen="www.pushplus.plus:443" '+public+'\n')
    command(jump,'chown holdarb-push:holdarb-push /home/holdarb-push/.ssh/authorized_keys')
    key=jump.get_transport().get_remote_server_key()
    stage='/home/ubuntu/hold-arb-stage'
    put(remote,stage+'/pushplus-known-hosts','64.83.47.88 '+key.get_name()+' '+key.get_base64()+'\n')
    command(remote,'sudo -n install -m 644 -o root -g root '+stage+'/pushplus-known-hosts /etc/hold-arb/pushplus-known-hosts')
    unit='''[Unit]
Description=Restricted PushPlus-only SSH forwarding
After=network-online.target
Wants=network-online.target
[Service]
User=holdarb-notify
Group=holdarb
ExecStart=/usr/bin/ssh -N -D 127.0.0.1:18444 -o ExitOnForwardFailure=yes -o BatchMode=yes -o StrictHostKeyChecking=yes -o UserKnownHostsFile=/etc/hold-arb/pushplus-known-hosts -o GlobalKnownHostsFile=/dev/null -o ServerAliveInterval=15 -o ServerAliveCountMax=3 -o IdentitiesOnly=yes -i /etc/hold-arb/pushplus-tunnel.key holdarb-push@64.83.47.88
Restart=always
RestartSec=5
NoNewPrivileges=true
ProtectSystem=strict
ProtectHome=true
PrivateTmp=true
MemoryMax=64M
[Install]
WantedBy=multi-user.target
'''
    put(remote,stage+'/holdarb-pushplus-tunnel.service',unit)
    command(remote,'sudo -n install -m 644 '+stage+'/holdarb-pushplus-tunnel.service /etc/systemd/system/holdarb-pushplus-tunnel.service && sudo -n systemctl daemon-reload && sudo -n systemctl enable --now holdarb-pushplus-tunnel')
    after=command(jump,'systemctl show prediction-bbo.service -p MainPID -p NRestarts -p ActiveState')
    assert before==after,'Japan collector status changed during isolated tunnel setup'
    report={'japan_collector_before':before,'japan_collector_after':after,'destination':'www.pushplus.plus:443','local_proxy':'socks5h://127.0.0.1:18444','credentials_logged':False}
    (root/'docs/pushplus-tunnel.json').write_text(json.dumps(report,indent=2),encoding='utf-8')
    print('Restricted notification tunnel installed; Japan collector PID and restart count unchanged.')
finally:
    remote.close();jump.close()
