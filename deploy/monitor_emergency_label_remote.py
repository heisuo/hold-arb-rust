from pathlib import Path
import gzip,hashlib,io,json,shlex
ROOT=Path(__file__).resolve().parents[1]
base=ROOT/'deploy/ireland_remote.py';ns={'__name__':'monitor_label_deploy','__file__':str(base)}
exec(compile(base.read_text().split('\ntry:\n',1)[0],str(base),'exec'),ns)
remote,jump=ns['remote'],ns['jump']
def run(cmd):
 _,o,e=remote.exec_command(cmd,timeout=90);out,err=o.read().decode(),e.read().decode()
 if o.channel.recv_exit_status():raise RuntimeError(err or out)
 return out
try:
 channel=jump.get_transport().open_channel('direct-tcpip',('185.18.221.148',22),('127.0.0.1',0),timeout=20)
 remote.connect('185.18.221.148',username='ubuntu',key_filename=str(Path.home()/'.ssh/lnvps_ed25519'),sock=channel,timeout=20,look_for_keys=False,allow_agent=False)
 stage='/home/ubuntu/holdarb-monitor-stage/emergency-label';run('install -d -m 700 '+stage)
 data=(ROOT/'target/release/monitord').read_bytes();digest=hashlib.sha256(data).hexdigest()
 with remote.open_sftp() as s:s.putfo(io.BytesIO(gzip.compress(data,compresslevel=1)),stage+'/monitord.gz')
 run('gzip -dc '+stage+'/monitord.gz > '+stage+'/monitord');assert run('sha256sum '+stage+'/monitord').split()[0]==digest
 code=r'''
import pathlib,subprocess,shutil,os,time,json,urllib.request,hashlib
root=pathlib.Path('/opt/hold-arb');backup=pathlib.Path('/var/backups/hold-arb')/('emergency-label-'+str(time.time_ns()));backup.mkdir(mode=0o700)
def pids():return {u:subprocess.check_output(['systemctl','show',u,'-p','MainPID','--value'],text=True).strip() for u in ['arbd','marketd','recond','notifyd','btcmon']}
before=pids();shutil.copy2(root/'monitord',backup/'monitord')
def find(x):
 if isinstance(x,dict):
  if x.get('window')==1790086800 and 'legs' in x:return x
  for v in x.values():
   if (r:=find(v)):return r
 elif isinstance(x,list):
  for v in x:
   if (r:=find(v)):return r
try:
 shutil.copy2('/home/ubuntu/holdarb-monitor-stage/emergency-label/monitord',root/'monitord.next');os.chmod(root/'monitord.next',0o755);os.replace(root/'monitord.next',root/'monitord')
 subprocess.run(['systemctl','restart','monitord'],check=True)
 for i in range(20):
  time.sleep(1)
  try:
   with urllib.request.urlopen('http://127.0.0.1:18790/api/history/1',timeout=2) as r:row=find(json.load(r))
   if row and row.get('emergency_exit'):break
  except Exception:pass
 else:raise RuntimeError('emergency label projection not confirmed')
 assert before==pids()
 print(json.dumps({'backup':str(backup),'sha256':hashlib.sha256((root/'monitord').read_bytes()).hexdigest(),'unaffected_pids':before,'pair':row}))
except Exception:
 shutil.copy2(backup/'monitord',root/'monitord.rollback');os.replace(root/'monitord.rollback',root/'monitord');subprocess.run(['systemctl','restart','monitord'],check=True);raise
'''
 report=json.loads(run('sudo -n python3 -c '+shlex.quote(code)));assert report['sha256']==digest
 (ROOT/'docs/monitor-emergency-label-deployment.json').write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding='utf-8');print(json.dumps(report,ensure_ascii=False,indent=2))
finally:remote.close();jump.close()
