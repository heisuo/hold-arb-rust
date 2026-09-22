"""Deploy only notifyd, preserve trading/quotes, back up and roll back on failure."""
from pathlib import Path
import gzip,hashlib,io,json,shlex,time
ROOT=Path(__file__).resolve().parents[1]
base=Path(__file__).with_name('ireland_remote.py')
ns={'__name__':'notify_watchdog_remote','__file__':str(base)}
exec(compile(base.read_text().split('\ntry:\n',1)[0],str(base),'exec'),ns)
remote,jump=ns['remote'],ns['jump']
def run(cmd):
 _,out,err=remote.exec_command(cmd,timeout=90)
 text,error=out.read().decode(),err.read().decode()
 if out.channel.recv_exit_status():raise RuntimeError(error or text)
 return text
try:
 channel=jump.get_transport().open_channel('direct-tcpip',('185.18.221.148',22),('127.0.0.1',0),timeout=20)
 remote.connect('185.18.221.148',username='ubuntu',key_filename=str(Path.home()/'.ssh/lnvps_ed25519'),sock=channel,timeout=20,auth_timeout=20,banner_timeout=20,look_for_keys=False,allow_agent=False)
 stage='/home/ubuntu/holdarb-notify-stage'
 run('install -d -m 700 '+stage)
 data=(ROOT/'target/release/notifyd').read_bytes();digest=hashlib.sha256(data).hexdigest()
 with remote.open_sftp() as sftp:
  sftp.putfo(io.BytesIO(gzip.compress(data,compresslevel=1)),stage+'/notifyd.gz')
 run('gzip -dc '+stage+'/notifyd.gz > '+stage+'/notifyd')
 assert run('sha256sum '+stage+'/notifyd').split()[0]==digest
 script=r'''
import pathlib,subprocess,hashlib,shutil,time,json,os,sqlite3
root=pathlib.Path('/opt/hold-arb');health=pathlib.Path('/var/lib/hold-arb/live/notifyd.health.json')
def run(*args):return subprocess.check_output(args,text=True).strip()
def pids():return {n:run('systemctl','show',n,'-p','MainPID','--value') for n in ['arbd','marketd','recond','monitord','btcmon']}
def digest(p):return hashlib.sha256(p.read_bytes()).hexdigest()
before=pids();config=pathlib.Path('/etc/hold-arb/config.toml');config_hash=digest(config)
assert run('systemctl','is-active','notifyd')=='active'
backup=pathlib.Path('/var/backups/hold-arb')/('notify-watchdog-'+str(time.time_ns()));backup.mkdir(mode=0o700)
shutil.copy2(root/'notifyd',backup/'notifyd')
subprocess.run(['systemctl','stop','notifyd'],check=True)
try:
 db=sqlite3.connect('file:/var/lib/hold-arb/live/notifications.sqlite?mode=ro',uri=True)
 target=sqlite3.connect(str(backup/'notifications.sqlite'));db.backup(target);target.close();db.close()
 shutil.copy2('/home/ubuntu/holdarb-notify-stage/notifyd',root/'notifyd.next');os.chmod(root/'notifyd.next',0o755)
 os.replace(root/'notifyd.next',root/'notifyd')
 subprocess.run(['systemctl','start','notifyd'],check=True)
 for i in range(20):
  time.sleep(1)
  h=json.loads(health.read_text())
  if h['pid']==int(run('systemctl','show','notifyd','-p','MainPID','--value')) and h['detail'].get('watchdog_version')==2:break
 else:raise RuntimeError('new notifier heartbeat not confirmed')
 assert digest(config)==config_hash
 assert before==pids(),'An unrelated service PID changed during deployment'
 print(json.dumps({'backup':str(backup),'sha256':digest(root/'notifyd'),'before':before,'after':pids(),'notify_pid':h['pid'],'watchdog_version':h['detail']['watchdog_version'],'utc_ns':time.time_ns()},ensure_ascii=False))
except Exception:
 subprocess.run(['systemctl','stop','notifyd'],check=True)
 shutil.copy2(backup/'notifyd',root/'notifyd.rollback');os.replace(root/'notifyd.rollback',root/'notifyd')
 subprocess.run(['systemctl','start','notifyd'],check=True)
 raise
'''
 report=json.loads(run('sudo -n python3 -c '+shlex.quote(script)))
 assert report['sha256']==digest
 (ROOT/'docs/notify-watchdog-deployment.json').write_text(json.dumps(report,indent=2),encoding='utf-8')
 # Prevent the already-staged user-run strategy installers reverting this notifier.
 with remote.open_sftp() as sftp:
  for local,name in [('install_entry_retry_stopped.py','install.py'),('install_emergency_settlement_stopped.py','install-emergency-settlement.py')]:
   sftp.put(str(ROOT/'deploy'/local),'/home/ubuntu/hold-arb-stage/entry-retry/'+name)
 print(json.dumps(report,indent=2))
finally:
 remote.close();jump.close()
