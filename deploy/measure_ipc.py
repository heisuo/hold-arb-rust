"""Run isolated Rust IPC diagnostic on Ireland via the existing pinned SSH jump."""
from pathlib import Path
import hashlib
import json

root = Path(__file__).resolve().parents[1]
helper = root / 'deploy/ireland_remote.py'
scope = {'__name__': 'ipc_diagnostic', '__file__': str(helper)}
exec(compile(helper.read_text(encoding='utf-8').split('\ntry:\n')[0], str(helper), 'exec'), scope)
jump, remote = scope['jump'], scope['remote']
try:
    channel = jump.get_transport().open_channel('direct-tcpip', ('185.18.221.148', 22), ('127.0.0.1', 0), timeout=20)
    remote.connect('185.18.221.148', username='ubuntu', key_filename=str(Path.home()/'.ssh/lnvps_ed25519'),
                   sock=channel, timeout=20, auth_timeout=20, banner_timeout=20, look_for_keys=False, allow_agent=False)
    binary = root/'target/release/examples/ipc_latency_probe'
    destination = '/home/ubuntu/hold-arb-stage/ipc-latency-probe'
    with remote.open_sftp() as sftp:
        sftp.put(str(binary), destination)
        sftp.chmod(destination, 0o700)
    _, out, err = remote.exec_command(destination+' 15', timeout=50)
    data, error = out.read().decode(), err.read().decode()
    if out.channel.recv_exit_status():
        raise RuntimeError(error)
    result = json.loads(data)
    result['host'] = '185.18.221.148'
    result['executable_sha256'] = hashlib.sha256(binary.read_bytes()).hexdigest()
    for scenario in result['scenarios']:
        assert scenario['dropped'] == [0, 0]
        assert scenario['received'] == [300, 15000]
    (root/'docs/ireland-ipc-cross-process.json').write_text(json.dumps(result, indent=2), encoding='utf-8')
    print(json.dumps(result, indent=2))
    _, out, _ = remote.exec_command('systemctl is-active marketd arbd recond notifyd')
    print('Ireland services: '+out.read().decode().strip().replace('\n', ', '))
finally:
    remote.close()
    jump.close()
