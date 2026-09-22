"""Ireland deployment over the host-pinned Japan SSH jump. Never logs credentials.

Run from Windows with DEPLOY_PASSWORD in the process environment. The Ireland
private SSH key remains local. The remote executable services are Rust only.
"""
from pathlib import Path
import hashlib
import gzip
import io
import json
import shlex
import sys

ROOT = Path(__file__).resolve().parents[1]
HELPER = Path(r'C:\heisuo\project\AI_design\prediction-bbo\admin_remote.py')
scope = {'__name__': 'ireland_jump', '__file__': str(HELPER)}
exec(compile(HELPER.read_text().split('\ntry:\n')[0], str(HELPER), 'exec'), scope)
jump = scope['client']
import paramiko

remote = paramiko.SSHClient()
remote.load_host_keys(str(Path.home() / '.ssh/known_hosts'))
remote.set_missing_host_key_policy(paramiko.RejectPolicy())

def run(command, timeout=180, allow_failure=False):
    _, out, err = remote.exec_command(command, timeout=timeout)
    stdout = out.read().decode(errors='replace')
    stderr = err.read().decode(errors='replace')
    status = out.channel.recv_exit_status()
    if stdout:
        print(stdout, end='', flush=True)
    if stderr:
        print(stderr, end='', file=sys.stderr, flush=True)
    if status and not allow_failure:
        raise RuntimeError(f'remote command failed with status {status}')
    return status

try:
    channel = jump.get_transport().open_channel('direct-tcpip', ('185.18.221.148', 22), ('127.0.0.1', 0), timeout=20)
    remote.connect('185.18.221.148', username='ubuntu', key_filename=str(Path.home() / '.ssh/lnvps_ed25519'),
                   sock=channel, timeout=20, auth_timeout=20, banner_timeout=20, look_for_keys=False, allow_agent=False)
    mode = sys.argv[1]
    if mode == 'check':
        run("sudo -n bash -c " + shlex.quote("systemctl is-active marketd arbd recond notifyd; systemctl --failed --no-pager; "
            "find /var/lib/hold-arb -maxdepth 2 -type f -name '*.health.json' -exec cat {} \\; ; "
            "du -sh /var/lib/hold-arb /dev/shm/hold-arb; "
            "find /var/lib/hold-arb -type f \\( -name '*.gz' -o -name '*quote*' -o -name '*sealed*' \\); "
            "test ! -e /var/lib/hold-arb/history && echo NO_QUOTE_HISTORY_DIRECTORY"), allow_failure=True)
        _, out, _ = jump.exec_command('systemctl is-active prediction-bbo.service')
        print('Japan original collector: ' + out.read().decode().strip())
    elif mode == 'exec':
        run(sys.argv[2], allow_failure='--allow-failure' in sys.argv)
    elif mode == 'maintenance-evidence':
        unit=(ROOT/'docs/maintenance-probe-unit.txt').read_text().strip()
        assert unit.startswith('holdarb-maintenance-probe-') and unit.replace('holdarb-maintenance-probe-','').isdigit()
        _,out,err=remote.exec_command('sudo -n cat /var/lib/hold-arb/shadow/maintenancecheck.json',timeout=30)
        data=out.read().decode();err.read()
        if out.channel.recv_exit_status():raise RuntimeError('probe evidence unavailable')
        report=json.loads(data)
        _,out,err=remote.exec_command('systemctl show '+unit+' -p ActiveState -p SubState -p Result -p ExecMainStatus -p NRestarts',timeout=30)
        report['service_status']=out.read().decode();err.read()
        label=sys.argv[2] if len(sys.argv)>2 else 'final'
        assert label in ['initial','final']
        (ROOT/('docs/ireland-maintenancecheck-'+label+'.json')).write_text(json.dumps(report,indent=2),encoding='utf-8')
        print(json.dumps({k:report[k] for k in ['elapsed_seconds','successes','failures','auth_refreshes','current_ready','last_error','windows','orders_submitted','service_status']},indent=2))
    elif mode == 'maintenancecheck':
        stage='/home/ubuntu/hold-arb-stage'
        path=ROOT/'target/release/maintenancecheck'
        with remote.open_sftp() as sftp:
            sftp.putfo(io.BytesIO(gzip.compress(path.read_bytes(),compresslevel=1)),stage+'/maintenancecheck.gz')
        run('gzip -dc '+stage+'/maintenancecheck.gz > '+stage+'/maintenancecheck')
        digest=hashlib.sha256(path.read_bytes()).hexdigest()
        run("printf '%s  %s\\n' "+shlex.quote(digest)+" "+stage+"/maintenancecheck | sha256sum -c -")
        run('sudo -n install -m 755 -o root -g root '+stage+'/maintenancecheck /opt/hold-arb/maintenancecheck')
        seconds=int(sys.argv[2]) if len(sys.argv)>2 else 1
        assert 0<seconds<=1800
        # A bounded transient read-only service; does not start/modify arbd.
        unit='holdarb-maintenance-probe-'+str(__import__('time').time_ns())
        run('sudo -n systemd-run --unit='+unit+' --uid=holdarb-trade --gid=holdarb -p Nice=10 -p CPUWeight=10 -p UMask=0007 -p RuntimeMaxSec='+str(seconds+120)+' /opt/hold-arb/maintenancecheck /etc/hold-arb/config.toml '+str(seconds))
        (ROOT/'docs/maintenance-probe-unit.txt').write_text(unit,encoding='utf-8')
        print(json.dumps({'probe_unit':unit,'seconds':seconds,'orders_submitted':0}))
    elif mode == 'http-owner-stopped':
        # Intentionally no start/restart command in this deployment path.
        run("test \"$(systemctl show arbd -p MainPID --value)\" = 0 && test \"$(systemctl show arbd -p ActiveState --value)\" = inactive")
        stage='/home/ubuntu/hold-arb-stage/http-owner-fix'
        run('mkdir -p '+stage)
        manifest={}
        with remote.open_sftp() as sftp:
            for name in ['arbd','maintenancecheck','sendpoolcheck']:
                data=(ROOT/'target/release'/name).read_bytes()
                manifest[name]=hashlib.sha256(data).hexdigest()
                sftp.putfo(io.BytesIO(gzip.compress(data,compresslevel=1)),stage+'/'+name+'.gz')
                print('Uploaded stopped-only fix: '+name,flush=True)
            with sftp.open(stage+'/manifest.json','w') as f:f.write(json.dumps(manifest))
            sftp.put(str(ROOT/'deploy/install_http_owner_stopped.py'),stage+'/install.py')
        for name in manifest:run('gzip -dc '+stage+'/'+name+'.gz > '+stage+'/'+name)
        _,out,err=remote.exec_command('sudo -n python3 '+stage+'/install.py',timeout=90)
        data=out.read().decode();error=err.read().decode()
        if out.channel.recv_exit_status():raise RuntimeError(error)
        report=json.loads(data)
        _,out,err=jump.exec_command('systemctl show prediction-bbo.service -p MainPID -p ActiveState -p NRestarts')
        report['japan_original_service']=out.read().decode();err.read()
        (ROOT/'docs/http-owner-deployment.json').write_text(json.dumps(report,indent=2),encoding='utf-8')
        old=json.loads((ROOT/'docs/ireland-release-sha256.json').read_text())
        old['arbd']=manifest['arbd']
        (ROOT/'docs/ireland-release-sha256.json').write_text(json.dumps(old,indent=2),encoding='utf-8')
        print(json.dumps(report,indent=2))
    elif mode in ('cash-stopped', 'rounding-stopped', 'expiry-stopped', 'tp-floor-stopped'):
        run('test "$(systemctl show arbd -p MainPID --value)" = 0 && test "$(systemctl show arbd -p ActiveState --value)" = inactive')
        label=mode.removesuffix('-stopped')
        stage='/home/ubuntu/hold-arb-stage/'+label+'-fix'
        run('mkdir -p '+stage)
        manifest={}
        with remote.open_sftp() as sftp:
            for name in ['arbd','cashreplaycheck','replaycheck']:
                data=(ROOT/'target/release'/name).read_bytes()
                manifest[name]=hashlib.sha256(data).hexdigest()
                sftp.putfo(io.BytesIO(gzip.compress(data,compresslevel=1)),stage+'/'+name+'.gz')
                print('Uploaded stopped-only '+label+' fix: '+name,flush=True)
            with sftp.open(stage+'/manifest.json','w') as f:f.write(json.dumps(manifest))
            sftp.put(str(ROOT/'deploy/install_cash_stopped.py'),stage+'/install.py')
        for name in manifest:run('gzip -dc '+stage+'/'+name+'.gz > '+stage+'/'+name)
        _,out,err=remote.exec_command('sudo -n python3 '+stage+'/install.py',timeout=90)
        data=out.read().decode();error=err.read().decode()
        if out.channel.recv_exit_status():raise RuntimeError(error)
        report=json.loads(data)
        (ROOT/('docs/'+label+'-deployment.json')).write_text(json.dumps(report,indent=2),encoding='utf-8')
        old=json.loads((ROOT/'docs/ireland-release-sha256.json').read_text())
        old.update(manifest)
        (ROOT/'docs/ireland-release-sha256.json').write_text(json.dumps(old,indent=2),encoding='utf-8')
        print(json.dumps(report,indent=2))
    elif mode == 'emergency-stopped':
        run('test "$(systemctl show arbd -p MainPID --value)" = 0 && test "$(systemctl show arbd -p ActiveState --value)" = inactive')
        stage='/home/ubuntu/hold-arb-stage/emergency-fix'
        run('mkdir -p '+stage)
        manifest={}
        with remote.open_sftp() as sftp:
            for name in ['arbd','notifyd','replaycheck']:
                data=(ROOT/'target/release'/name).read_bytes()
                manifest[name]=hashlib.sha256(data).hexdigest()
                sftp.putfo(io.BytesIO(gzip.compress(data,compresslevel=1)),stage+'/'+name+'.gz')
                print('Uploaded stopped-only emergency fix: '+name,flush=True)
            with sftp.open(stage+'/manifest.json','w') as f:f.write(json.dumps(manifest))
            sftp.put(str(ROOT/'deploy/install_emergency_stopped.py'),stage+'/install.py')
        for name in manifest:run('gzip -dc '+stage+'/'+name+'.gz > '+stage+'/'+name)
        _,out,err=remote.exec_command('sudo -n python3 '+stage+'/install.py',timeout=90)
        data=out.read().decode();error=err.read().decode()
        if out.channel.recv_exit_status():raise RuntimeError(error)
        report=json.loads(data)
        (ROOT/'docs/emergency-deployment.json').write_text(json.dumps(report,indent=2),encoding='utf-8')
        old=json.loads((ROOT/'docs/ireland-release-sha256.json').read_text())
        old.update(manifest)
        (ROOT/'docs/ireland-release-sha256.json').write_text(json.dumps(old,indent=2),encoding='utf-8')
        print(json.dumps(report,indent=2))
    elif mode in ('accountcheck','privatecheck','recoverycheck','orderinspect','connectioninspect','sendpoolcheck','replaycheck','cashreplaycheck'):
        stage='/home/ubuntu/hold-arb-stage'
        sftp=remote.open_sftp()
        try:
            sftp.putfo(io.BytesIO(gzip.compress((ROOT/'target/release'/mode).read_bytes(),compresslevel=1)),stage+'/'+mode+'.gz')
        finally:
            sftp.close()
        run('gzip -dc '+stage+'/'+mode+'.gz > '+stage+'/'+mode)
        digest=hashlib.sha256((ROOT/'target/release'/mode).read_bytes()).hexdigest()
        run("printf '%s  %s\\n' "+shlex.quote(digest)+" "+stage+"/"+mode+" | sha256sum -c -")
        run('sudo -n install -m 755 -o root -g root '+stage+'/'+mode+' /opt/hold-arb/'+mode)
        _,out,err=remote.exec_command('sudo -n -u holdarb-trade /opt/hold-arb/'+mode+' /etc/hold-arb/config.toml',timeout=90)
        data=out.read().decode(); err.read()
        if out.channel.recv_exit_status(): raise RuntimeError('account check failed; raw output withheld')
        report=json.loads(data)
        (ROOT/('docs/ireland-'+mode+'.json')).write_text(data,encoding='utf-8')
        print(json.dumps(report,indent=2))
    elif mode == 'pushplus':
        # The private token travels over pinned SSH only, never in a command line.
        token_file = ROOT/'pushplus.local.env'
        value = token_file.read_text(encoding='utf-8').strip()
        env=dict(line.split('=',1) for line in value.splitlines() if line)
        assert set(env)<= {'PUSHPLUS_TOKEN','PUSHPLUS_PROXY'} and len(env['PUSHPLUS_TOKEN']) == 32
        if 'PUSHPLUS_PROXY' in env: assert env['PUSHPLUS_PROXY']=='socks5h://127.0.0.1:18444'
        stage='/home/ubuntu/hold-arb-stage'
        sftp=remote.open_sftp()
        try:
            with sftp.open(stage+'/pushplus.env','w') as f:
                f.chmod(0o600)
                f.write(value+'\n')
            sftp.put(str(ROOT/'target/release/notifyd'), stage+'/notifyd.next')
        finally:
            sftp.close()
        digest=hashlib.sha256((ROOT/'target/release/notifyd').read_bytes()).hexdigest()
        run("printf '%s  %s\\n' "+shlex.quote(digest)+" "+stage+"/notifyd.next | sha256sum -c -")
        code='''import pathlib,re,time,shutil
p=pathlib.Path('/etc/hold-arb/config.toml')
s=p.read_text()
assert re.search(r'^mode\\s*=\\s*"shadow"',s,re.M)
t,n=re.subn(r'(\\[notifications\\]\\s*\\nenabled\\s*=\\s*)false',r'\\g<1>true',s,count=1)
if n:
 shutil.copy2(p,str(p)+'.before-pushplus-'+str(int(time.time())))
 p.write_text(t)
assert re.search(r'\\[notifications\\]\\s*\\nenabled\\s*=\\s*true',t)
'''
        run('sudo -n python3 -c '+shlex.quote(code))
        run('sudo -n install -m 600 -o root -g root '+stage+'/pushplus.env /etc/hold-arb/pushplus.env && rm -- '+stage+'/pushplus.env')
        run('sudo -n systemctl stop notifyd && sudo -n install -m 755 -o root -g root '+stage+'/notifyd.next /opt/hold-arb/notifyd && sudo -n systemctl start notifyd')
        print('PushPlus configured; only Ireland notifier restarted; SHADOW mode retained.')
    elif mode == 'credentials-authcheck':
        # Migrate only fields used by the Rust signer, never unrelated test/SSH config.
        stage='/home/ubuntu/hold-arb-stage'
        predict=json.loads((ROOT.parent/'predict_api_test/config.local.json').read_text(encoding='utf-8'))
        predict=predict.get('predict',predict)
        poly=json.loads((ROOT.parent/'polymarket_api_test/config.local.json').read_text(encoding='utf-8'))
        poly=poly.get('polymarket',poly)
        configs={
            'predict.local.json':{k:predict[k] for k in ['account_address','signer_private_key','api_key']},
            'poly.local.json':{k:poly[k] for k in ['wallet_address','signer_private_key','api_key','api_secret','passphrase'] if k in poly},
        }
        sftp=remote.open_sftp()
        try:
            for name,content in configs.items():
                with sftp.open(stage+'/'+name,'w') as f:
                    f.chmod(0o600)
                    f.write(json.dumps(content))
                run(f'sudo -n install -m 600 -o holdarb-trade -g holdarb {stage}/{name} /etc/hold-arb/{name} && rm -- {stage}/{name}')
        finally:
            sftp.close()
        _, out, err=remote.exec_command('sudo -n -u holdarb-trade /opt/hold-arb/authcheck /etc/hold-arb/config.toml',timeout=40)
        data=out.read().decode()
        # Keep arbitrary error output out of credential migration diagnostics.
        err.read()
        if out.channel.recv_exit_status(): raise RuntimeError('readonly authcheck failed; credentials not logged')
        report=json.loads(data)
        (ROOT/'docs/ireland-authcheck.json').write_text(data,encoding='utf-8')
        assert all(r['authenticated'] and r['orders_submitted']==0 for r in report)
        print('Both venue authentication checks passed; credential files 0600; no orders or approvals submitted.')
    elif mode == 'verify-restart':
        # Controlled fault/recovery check of Ireland shadow services only.
        code = '''import json,pathlib,subprocess,time
base=pathlib.Path('/var/lib/hold-arb')
def health():
 return {n:json.loads(p.read_text()) for n,p in {
  'predict':base/'marketd-predict.health.json','poly':base/'marketd-poly.health.json',
  'arbd':base/'shadow/arbd.health.json'}.items()}
before=health()
subprocess.run(['systemctl','restart','marketd'],check=True)
deadline=time.monotonic()+25
recovered=None
while time.monotonic()<deadline:
 time.sleep(1)
 after=health()
 if (after['predict']['pid']!=before['predict']['pid']
     and after['poly']['pid']!=before['poly']['pid']
     and after['arbd']['pid']==before['arbd']['pid']
     and after['arbd']['detail']['frames']>before['arbd']['detail']['frames']
     and after['predict']['detail']['feed']['frames']>2
     and after['poly']['detail']['feed']['frames']>2):
  maps=pathlib.Path('/proc/'+str(after['arbd']['pid'])+'/maps').read_text().splitlines()
  mapped={}
  for name in ['predict','poly']:
   ring='/dev/shm/hold-arb/'+name+'.ring'
   inode=pathlib.Path(ring).stat().st_ino
   mapped[name]=any(line.split()[4]==str(inode) and line.endswith(ring) for line in maps)
  if all(mapped.values()): recovered=time.time();break
assert recovered,'collector restarted but same strategy process did not recover'
assert not after['arbd']['detail']['paused']
assert not (base/'history').exists()
for n in ['predict','poly']:
 assert after[n]['detail']['archive_enabled'] is False
 assert after[n]['detail']['ipc_dropped']==0
assert after['arbd']['detail']['real_orders']==0
evidence={'before':before,'after':after,'recovered_utc':recovered,'current_ring_mappings':mapped,
 'same_strategy_pid':True,'no_quote_history':True,'real_orders':0}
print(json.dumps(evidence,indent=2))
'''
        command = 'sudo -n python3 -c ' + shlex.quote(code)
        _, out, err = remote.exec_command(command,timeout=45)
        data=out.read().decode()
        error=err.read().decode()
        if out.channel.recv_exit_status():
            raise RuntimeError(error)
        (ROOT/'docs/ireland-restart-verification.json').write_text(data,encoding='utf-8')
        print('Collector restart verified: same strategy PID, fresh frames, no history, no real orders.',flush=True)
    elif mode == 'evidence':
        code = '''import hashlib,json,pathlib,subprocess,time
base=pathlib.Path('/var/lib/hold-arb')
health={str(p.relative_to(base)):json.loads(p.read_text()) for p in base.glob('**/*.health.json')}
markets=[]
for p in (base/'markets').glob('*.json'):
 m=json.loads(p.read_text());markets.append({'venue':m['venue'],'window':m['window'],
 'written_at':p.stat().st_mtime,'prewarm_seconds':round(m['window']-p.stat().st_mtime,3)})
records=[]
p=base/'shadow/public-intents.jsonl'
if p.exists(): records=[json.loads(line) for line in p.read_text().splitlines() if line.strip()]
ids=[r['id'] for r in records if r['kind']=='shadow_intent']
bins={name:hashlib.sha256(pathlib.Path('/opt/hold-arb',name).read_bytes()).hexdigest()
 for name in ['marketd','arbd','recond','notifyd','preflight','replay','authcheck','accountcheck','privatecheck','recoverycheck']}
print(json.dumps({'utc':time.time(),'health':health,'markets':markets,'binary_sha256':bins,
 'signals_total':len(ids),'signal_ids_unique':len(set(ids))==len(ids),
 'running_binary_sha256':{name:hashlib.sha256(pathlib.Path('/proc',subprocess.check_output(['systemctl','show',name,'-p','MainPID','--value'],text=True).strip(),'exe').read_bytes()).hexdigest() for name in ['marketd','arbd','recond','notifyd']},
 'shadow_config': 'mode = \"shadow\"' in pathlib.Path('/etc/hold-arb/config.toml').read_text(),
 'scheduling':subprocess.check_output(['systemctl','show','marketd','arbd','recond','notifyd','-p','Id','-p','CPUWeight','-p','Nice']).decode(),
 'history_directory_exists':(base/'history').exists(),
 'services':subprocess.check_output(['systemctl','show','marketd','arbd','recond','notifyd',
 '-p','Id','-p','ActiveState','-p','UnitFileState','-p','NRestarts','-p','MemoryCurrent','-p','CPUUsageNSec']).decode(),
 'storage_bytes':subprocess.check_output(['du','-sb',str(base),'/dev/shm/hold-arb']).decode()},indent=2))
'''
        _, out, err = remote.exec_command('sudo -n python3 -c '+shlex.quote(code),timeout=30)
        data=out.read().decode()
        error=err.read().decode()
        if out.channel.recv_exit_status(): raise RuntimeError(error)
        result=json.loads(data)
        assert result['binary_sha256']==json.loads((ROOT/'docs/ireland-release-sha256.json').read_text())
        assert result['signal_ids_unique'] and not result['history_directory_exists']
        assert result['shadow_config']
        assert all(result['running_binary_sha256'][n]==result['binary_sha256'][n] for n in result['running_binary_sha256'])
        _, out, err = jump.exec_command('systemctl show prediction-bbo.service -p ActiveState -p MainPID -p ActiveEnterTimestamp -p NRestarts')
        result['japan_original_service']=out.read().decode()
        (ROOT/'docs/ireland-deployment-evidence.json').write_text(json.dumps(result,indent=2),encoding='utf-8')
        print(json.dumps({'signals_total':result['signals_total'],'markets_observed':len(result['markets']),
            'unique_signal_ids':True,'release_hashes_verified':True,'quote_history':False,
            'japan_original_service':result['japan_original_service']},indent=2))
    elif mode == 'benchmark':
        benches=sorted((ROOT/'target/release/deps').glob('orders-*'),key=lambda p:p.stat().st_mtime,reverse=True)
        bench=next(p for p in benches if p.is_file() and p.suffix=='')
        with remote.open_sftp() as sftp:
            sftp.put(str(bench),'/home/ubuntu/hold-arb-stage/orders-mock-benchmark')
            sftp.chmod('/home/ubuntu/hold-arb-stage/orders-mock-benchmark',0o700)
        _, out, err = remote.exec_command('nice -n 10 /home/ubuntu/hold-arb-stage/orders-mock-benchmark',timeout=60)
        data=out.read().decode()
        error=err.read().decode()
        if out.channel.recv_exit_status():
            raise RuntimeError(error)
        report=json.loads(data)
        assert report['real_orders']==0 and report['mode']=='MOCK_NO_NETWORK'
        (ROOT/'docs/ireland-orders-mock-benchmark.json').write_text(data,encoding='utf-8')
        print(data)
    elif mode == 'quiet-notify':
        stage = '/home/ubuntu/hold-arb-stage'
        path = ROOT/'target/release/notifyd'
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        with remote.open_sftp() as sftp:
            sftp.put(str(path), stage+'/notifyd.quiet')
        run("printf '%s  %s\\n' "+shlex.quote(digest)+" "+stage+"/notifyd.quiet | sha256sum -c -")
        code='''import pathlib,subprocess,shutil,os,time,json,sqlite3,hashlib
p=pathlib.Path('/opt/hold-arb/notifyd')
config=pathlib.Path('/etc/hold-arb/config.toml')
original=config.read_bytes()
assert b'mode = "shadow"' in original
def cmd(*a): return subprocess.check_output(a,text=True).strip()
services=['marketd','arbd','recond']
before={s:cmd('systemctl','show',s,'-p','MainPID','--value') for s in services}
backup=pathlib.Path('/var/backups/hold-arb')/('quiet-notify-'+str(time.time_ns()))
backup.mkdir(mode=0o700)
shutil.copy2(p,backup/'notifyd')
cmd('systemctl','stop','notifyd')
try:
 db=sqlite3.connect('/var/lib/hold-arb/shadow/notifications.sqlite')
 with sqlite3.connect(backup/'notifications.sqlite') as saved: db.backup(saved)
 db.close()
 pending=p.with_suffix('.next')
 shutil.copyfile('/home/ubuntu/hold-arb-stage/notifyd.quiet',pending)
 os.chmod(pending,0o755)
 pending.replace(p)
 cmd('systemctl','start','notifyd')
 assert cmd('systemctl','is-active','notifyd')=='active'
except Exception:
 cmd('systemctl','stop','notifyd')
 pending=p.with_suffix('.rollback')
 shutil.copy2(backup/'notifyd',pending)
 pending.replace(p)
 cmd('systemctl','start','notifyd')
 raise
assert before=={s:cmd('systemctl','show',s,'-p','MainPID','--value') for s in services}
assert original==config.read_bytes()
print(json.dumps({'backup':str(backup),'other_processes_unchanged':before,'config_unchanged':True,'notification_policy':'runtime faults and two-hour reports','sha256':hashlib.sha256(p.read_bytes()).hexdigest()}))
'''
        run('sudo -n python3 -c '+shlex.quote(code))
        manifest_path=ROOT/'docs/ireland-release-sha256.json'
        manifest=json.loads(manifest_path.read_text())
        manifest['notifyd']=digest
        manifest_path.write_text(json.dumps(manifest,indent=2))
    elif mode == 'report-preview':
        stage='/home/ubuntu/hold-arb-stage'
        path=ROOT/'target/release/reportpreview'
        with remote.open_sftp() as sftp:
            sftp.put(str(path),stage+'/reportpreview')
        digest=hashlib.sha256(path.read_bytes()).hexdigest()
        run("printf '%s  %s\\n' "+shlex.quote(digest)+" "+stage+"/reportpreview | sha256sum -c -")
        run('sudo -n install -m 755 -o root -g root '+stage+'/reportpreview /opt/hold-arb/reportpreview')
        _,out,err=remote.exec_command('sudo -n -u holdarb-notify /opt/hold-arb/reportpreview /etc/hold-arb/config.toml',timeout=30)
        data=out.read().decode();err.read()
        if out.channel.recv_exit_status(): raise RuntimeError('preview failed')
        (ROOT/'docs/pushplus-preview.txt').write_text(data,encoding='utf-8')
        print(data)
    elif mode in ('app-single-tier', 'single-shot', 'runtime-update'):
        stage = '/home/ubuntu/hold-arb-stage'
        manifest = {}
        previous=json.loads((ROOT/'docs/ireland-release-sha256.json').read_text()) if (ROOT/'docs/ireland-release-sha256.json').exists() else {}
        changed=[]
        with remote.open_sftp() as sftp:
            for name in ('marketd','arbd','recond','notifyd','preflight','replay','authcheck','accountcheck','privatecheck','recoverycheck'):
                path = ROOT/'target/release'/name
                data=path.read_bytes()
                manifest[name] = hashlib.sha256(data).hexdigest()
                if mode=='runtime-update' and previous.get(name)==manifest[name]:
                    print(f'Reuse checksum-verified stage: {name}',flush=True)
                    continue
                sftp.putfo(io.BytesIO(gzip.compress(data,compresslevel=1)), f'{stage}/target/release/{name}.gz')
                changed.append(name)
                print(f'Uploaded compressed {name}', flush=True)
            activation = 'activate_runtime.py' if mode == 'runtime-update' else ('activate_single_shot.py' if mode == 'single-shot' else 'activate_app_single_tier.py')
            for name in ('single_tier_profile.py', activation):
                sftp.put(str(ROOT/'deploy'/name), f'{stage}/{name}')
            with sftp.open(stage+'/SHA256SUMS','w') as f:
                f.write(''.join(f'{digest}  target/release/{name}\n' for name,digest in manifest.items()))
        unpack="import gzip,pathlib,shutil; base=pathlib.Path('/home/ubuntu/hold-arb-stage/target/release'); names="+repr(changed)+";\nfor name in names:\n p=base/name; tmp=base/(name+'.unpacked');\n with gzip.open(str(p)+'.gz','rb') as src,tmp.open('wb') as dst: shutil.copyfileobj(src,dst)\n tmp.chmod(0o755); tmp.replace(p)"
        run('python3 -c '+shlex.quote(unpack))
        run(f'cd {stage} && sha256sum -c SHA256SUMS && sudo -n python3 {stage}/{activation}')
        (ROOT/'docs/ireland-release-sha256.json').write_text(json.dumps(manifest,indent=2))
        print('Single-tier profile deployed; Japan untouched; SHADOW only.')
    elif mode == 'refresh':
        stage = '/home/ubuntu/hold-arb-stage'
        sftp = remote.open_sftp()
        manifest = {}
        for name in ('marketd','arbd','recond','notifyd','preflight','replay','authcheck','accountcheck','privatecheck','recoverycheck'):
            path = ROOT/'target/release'/name
            manifest[name] = hashlib.sha256(path.read_bytes()).hexdigest()
            sftp.put(str(path), f'{stage}/target/release/{name}')
            print(f'Uploaded {name}', flush=True)
        for path in (ROOT/'deploy').glob('*.service'):
            sftp.put(str(path), f'{stage}/deploy/{path.name}')
        sftp.put(str(ROOT/'deploy/install-shadow.sh'), f'{stage}/deploy/install-shadow.sh')
        checksum = ''.join(f'{digest}  target/release/{name}\n' for name,digest in manifest.items())
        with sftp.open(stage+'/SHA256SUMS','w') as f:
            f.write(checksum)
        benches = sorted((ROOT/'target/release/deps').glob('orders-*'), key=lambda p:p.stat().st_mtime, reverse=True)
        bench = next(p for p in benches if p.is_file() and p.suffix == '')
        sftp.put(str(bench), stage+'/orders-mock-benchmark')
        sftp.chmod(stage+'/orders-mock-benchmark',0o700)
        sftp.close()
        run(f'cd {stage} && sha256sum -c SHA256SUMS && '
            'sudo -n systemctl stop arbd marketd recond notifyd && '
            'sudo -n bash deploy/install-shadow.sh && '
            'sudo -n systemctl start marketd arbd recond notifyd')
        (ROOT/'docs/ireland-release-sha256.json').write_text(json.dumps(manifest,indent=2))
        print('Ireland services refreshed; Japan untouched.',flush=True)
    elif mode == 'deploy':
        # Only a dedicated, enumerated staging directory is modified.
        stage = '/home/ubuntu/hold-arb-stage'
        run(f'umask 077 && mkdir -p {stage}/target/release {stage}/deploy')
        sftp = remote.open_sftp()
        manifest = {}
        for name in ('marketd','arbd','recond','notifyd','preflight','replay','authcheck','accountcheck','privatecheck','recoverycheck'):
            path = ROOT / 'target/release' / name
            digest = hashlib.sha256(path.read_bytes()).hexdigest()
            manifest[name] = digest
            sftp.put(str(path), f'{stage}/target/release/{name}')
            print(f'Uploaded {name}', flush=True)
        for path in (ROOT / 'deploy').glob('*.service'):
            sftp.put(str(path), f'{stage}/deploy/{path.name}')
        sftp.put(str(ROOT/'deploy/install-shadow.sh'), f'{stage}/deploy/install-shadow.sh')
        text = (ROOT / 'config.example.toml').read_text().replace('archive_enabled = true','archive_enabled = false')
        predict = json.loads((ROOT.parent/'predict_api_test/config.local.json').read_text())
        predict = predict.get('predict',predict)
        poly = json.loads((ROOT.parent/'polymarket_api_test/config.local.json').read_text())
        poly = poly.get('polymarket',poly)
        text = text.replace('predict_address = ""', 'predict_address = '+json.dumps(predict['account_address']))
        text = text.replace('poly_address = ""', 'poly_address = '+json.dumps(poly.get('account_address',poly.get('wallet_address'))))
        def put_private(name, value):
            # File is created 0600 before the first secret byte is written.
            f = sftp.open(f'{stage}/{name}', 'w')
            f.chmod(0o600)
            f.write(value)
            f.close()
        put_private('config.example.toml', text)
        put_private('feed.env', 'PREDICT_API_KEY='+predict['api_key']+'\n')
        put_private('SHA256SUMS', ''.join(f'{digest}  target/release/{name}\n' for name,digest in manifest.items()))
        sftp.close()
        run(f'cd {stage} && sha256sum -c SHA256SUMS && sudo -n bash deploy/install-shadow.sh')
        # Do not overwrite a running deployment's configuration on a later repeat.
        run(f'sudo -n install -m 600 -o root -g root {stage}/feed.env /etc/hold-arb/feed.env && '
            f'rm -- {stage}/feed.env && sudo -n systemctl enable --now marketd arbd recond notifyd')
        (ROOT/'docs/ireland-release-sha256.json').write_text(json.dumps(manifest,indent=2))
        print('Ireland shadow services installed; no signing keys or orders submitted.', flush=True)
    else:
        raise ValueError('expected deploy/refresh/check/exec')
finally:
    remote.close()
    jump.close()
