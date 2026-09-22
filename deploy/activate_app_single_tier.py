"""Run on Ireland as root after SHA verification; never starts live execution."""
from pathlib import Path
import json
import os
import re
import shutil
import sqlite3
import subprocess
import time
from single_tier_profile import configure

STAGE = Path('/home/ubuntu/hold-arb-stage')
CONFIG = Path('/etc/hold-arb/config.toml')
BINS = ['marketd', 'arbd', 'recond', 'notifyd', 'preflight', 'replay',
        'authcheck', 'accountcheck', 'privatecheck', 'recoverycheck']


def command(*args):
    return subprocess.check_output(args, text=True).strip()


before = CONFIG.read_text()
stat = CONFIG.stat()
after = configure(before)
assert 'archive_enabled = false' in after
assert re.search(r'\[notifications\][^\[]*enabled\s*=\s*true', after)
collector_pid = command('systemctl', 'show', 'marketd', '-p', 'MainPID', '--value')
backup = Path('/var/backups/hold-arb') / ('app-tier-' + str(time.time_ns()))
backup.mkdir(parents=True, mode=0o700)
shutil.copy2(CONFIG, backup / 'config.toml')
for name in BINS:
    shutil.copy2(Path('/opt/hold-arb') / name, backup / name)

command('systemctl', 'stop', 'arbd', 'notifyd')
try:
    for name in BINS:
        dest = Path('/opt/hold-arb') / name
        pending = dest.with_suffix('.next')
        shutil.copyfile(STAGE / 'target/release' / name, pending)
        os.chmod(pending, 0o755)
        os.chown(pending, 0, 0)
        pending.replace(dest)
    pending = CONFIG.with_suffix('.next')
    shutil.copy2(CONFIG, pending)
    os.chown(pending, stat.st_uid, stat.st_gid)
    pending.write_text(after)
    pending.replace(CONFIG)
    db = sqlite3.connect('/var/lib/hold-arb/shadow/notifications.sqlite')
    with sqlite3.connect(backup / 'notifications.sqlite') as saved:
        db.backup(saved)
    state_row = db.execute("select value from kv where key='alerts'").fetchone()
    state = json.loads(state_row[0]) if state_row else {'active': {}}
    state['healthy_since'] = {}
    last = state.setdefault('last_sent', {})
    # Old recoveries were emitted without retaining cooldown. Seed their last times.
    for (notice_id,) in db.execute("select id from outbox where status='accepted'"):
        m = re.fullmatch(r'shadow-recovery-(marketd-predict|marketd-poly|arbd|recond)-(\d+)', notice_id)
        if m:
            name, stamp = m.group(1), int(m.group(2))
            if stamp > last.get(name, [0, 0])[0]:
                last[name] = [stamp, 2]
    db.execute("insert or replace into kv(key,value) values('alerts',?)", (json.dumps(state),))
    suppressed = db.execute("update outbox set status='suppressed_superseded',error='obsolete recovery replaced by debounced monitoring' where status='pending' and id like 'shadow-recovery-%'").rowcount
    db.execute("insert or ignore into outbox(id,title,content,priority,status,attempts,next) values(?,?,?,3,'pending',0,0)", (
        'shadow-app-080-tp097-v2', '[SHADOW] APP 推送与单档配置已更新',
        '现在推送到 PushPlus APP。只启用 0.80 档，每腿 5 份；入场检查卖一价之和 <= 0.80，止盈检查买一价之和 >= 0.97。当前仍是 SHADOW 观察模式，真实下单 0。恢复提示需连续健康 30 秒，同类告警 15 分钟去重。'))
    db.commit()
    db.close()
    command('systemctl', 'start', 'arbd', 'notifyd')
    assert command('systemctl', 'is-active', 'arbd') == 'active'
    assert command('systemctl', 'is-active', 'notifyd') == 'active'
except Exception:
    command('systemctl', 'stop', 'arbd', 'notifyd')
    for name in BINS:
        dest = Path('/opt/hold-arb') / name
        pending = dest.with_suffix('.rollback')
        shutil.copy2(backup / name, pending)
        pending.replace(dest)
    shutil.copy2(backup / 'config.toml', CONFIG)
    os.chown(CONFIG, stat.st_uid, stat.st_gid)
    command('systemctl', 'start', 'arbd', 'notifyd')
    raise
assert command('systemctl', 'show', 'marketd', '-p', 'MainPID', '--value') == collector_pid
print(json.dumps({'backup': str(backup), 'collector_pid_unchanged': collector_pid,
                  'mode': 'shadow', 'channel': 'app', 'entry': '0.80', 'tp_bid_sum': '0.97',
                  'obsolete_pending_recoveries_suppressed': suppressed, 'activated_utc': time.time()}))
