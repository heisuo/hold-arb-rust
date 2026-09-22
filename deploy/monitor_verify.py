"""Read-only deployment checks; saved reports never include credentials."""
from pathlib import Path
import base64,json,shlex,subprocess,sys,time,urllib.request,urllib.error
ROOT=Path(__file__).resolve().parents[1]
def remote(code):
    r=subprocess.run([sys.executable,str(ROOT/'deploy/ireland_remote.py'),'exec','sudo -n python3 -c '+shlex.quote(code)],capture_output=True,text=True,encoding='utf-8',check=True)
    return json.loads(r.stdout)
code=r'''
import pathlib,subprocess,json,struct,time,hashlib
out={'utc':time.time(),'services':{},'rings':{}}
for unit in ['arbd','marketd','recond','notifyd','monitord','holdarb-web']:
 s=subprocess.check_output(['systemctl','show',unit,'-p','MainPID','-p','ActiveState','-p','CPUUsageNSec','-p','MemoryCurrent'],text=True)
 out['services'][unit]=dict(line.split('=',1) for line in s.splitlines() if '=' in line)
for venue in ['predict','poly']:
 with open('/dev/shm/hold-arb/'+venue+'.ring','rb') as f:h=f.read(64)
 v=struct.unpack('<8Q',h);out['rings'][venue]={'boot':v[3],'head':v[4],'tail':v[5],'dropped':v[6]}
for p in ['/opt/hold-arb/arbd','/etc/hold-arb/config.toml']:out[p]=hashlib.sha256(pathlib.Path(p).read_bytes()).hexdigest()
out['accounts']={p.stem:json.loads(p.read_text()) for p in pathlib.Path('/var/lib/hold-arb/live/pairs').glob('*.json')}
out['trade_health']=json.loads(pathlib.Path('/var/lib/hold-arb/live/arbd.health.json').read_text())
print(json.dumps(out))
'''
label=sys.argv[1];sample=remote(code)
if label=='final':
    access=json.loads((ROOT/'monitor-access.local.json').read_text())
    opener=urllib.request.build_opener()
    auth='Basic '+base64.b64encode((access['username']+':'+access['password']).encode()).decode()
    def request(path,authorized=True,method='GET'):
        r=urllib.request.Request(access['url']+path,headers={'Authorization':auth} if authorized else {},method=method)
        try:
            with opener.open(r,timeout=12) as response:return response.status,response.read()
        except urllib.error.HTTPError as e:return e.code,e.read()
    statuses={}
    for path in ['/','/api/state','/api/history/1','/app.js','/style.css']:
        status,_=request(path,False);assert status==401,(path,status);statuses[path]=status
    assert request('/api/state',True,'POST')[0]==403
    assert request('/etc/passwd')[0]==404
    samples=[]
    for _ in range(4):
        status,body=request('/api/state');assert status==200
        data=json.loads(body);assert 'warming' not in data;samples.append(data);time.sleep(1)
    assert samples[-1]['sequence']>samples[0]['sequence']
    assert all(not d['warnings'] for d in samples),[d['warnings'] for d in samples]
    assert all(time.time()*1000-d['generated_ms']<10_000 for d in samples)
    rows=[]
    for page in range(1,samples[-1]['history_pages']+1):
        status,body=request('/api/history/'+str(page));assert status==200;rows+=json.loads(body)['pairs']
    checked=0
    for row in rows:
        a=sample['accounts'].get(row['id'])
        if not a or not a['completed_ns']:continue
        e=a['exact'];expected=sum(int(x) for x in e['sale_net'])+sum(int(x) for x in e['entitlement'])-sum(int(x) for x in e['cash_cost'])
        assert abs(row['pnl']-expected/1e18)<1e-10,(row['id'],row['pnl'],expected/1e18)
        checked+=1
    wire=json.dumps(samples+rows)
    for bad in ['pred_sk_','private_key','signature','signed_ns','Authorization','request_body']:assert bad not in wire
    before=json.loads((ROOT/'docs/monitor-before.json').read_text())
    unchanged={u:sample['services'][u]['MainPID']==before['services'][u]['MainPID'] for u in ['arbd','marketd','recond','notifyd']}
    if not all(unchanged.values()):
        # A separate, user-authorized take-profit repair was deployed in another
        # task while this monitor was being verified. Keep that difference explicit.
        deployment=json.loads((ROOT/'docs/tp-floor-deployment.json').read_text())
        assert all(unchanged[u] for u in ['marketd','recond','notifyd'])
        assert sample['/opt/hold-arb/arbd']==deployment['binary_sha256']['arbd']
        sample['concurrent_trading_deployment']={'evidence':'docs/tp-floor-deployment.json','arbd_sha256':sample['/opt/hold-arb/arbd'],'old_pid':before['services']['arbd']['MainPID'],'new_pid':sample['services']['arbd']['MainPID'],'monitor_commands_restart_arbd':False}
    else:
        assert before['/opt/hold-arb/arbd']==sample['/opt/hold-arb/arbd']
    assert before['/etc/hold-arb/config.toml']==sample['/etc/hold-arb/config.toml']
    sample['verification']={'unauthenticated':statuses,'post':403,'filesystem_path':404,'tls_verified':access['url'].startswith('https://'),'sequence_advance':samples[-1]['sequence']-samples[0]['sequence'],'exact_accounts_matched':checked,'pids_unchanged':unchanged,'summary':samples[-1]['summary'],'active':samples[-1]['active'],'warnings':samples[-1]['warnings'],'ring_drop_delta':{v:sample['rings'][v]['dropped']-before['rings'][v]['dropped'] for v in ['predict','poly']}}
    print(json.dumps(sample['verification'],ensure_ascii=False,indent=2))
(ROOT/('docs/monitor-'+label+'.json')).write_text(json.dumps(sample,ensure_ascii=False,indent=2),encoding='utf-8')
print('Saved monitor-'+label+'.json')
