#!/usr/bin/env bash
set -euo pipefail
# Installs files and accounts. Does not stop the existing collector or enable trading.
test "$(id -u)" = 0
getent group holdarb >/dev/null || groupadd --system holdarb
for user in holdarb-feed holdarb-trade holdarb-notify; do
    id "$user" >/dev/null 2>&1 || useradd --system --gid holdarb --shell /usr/sbin/nologin "$user"
done
install -d -m 2770 -o holdarb-feed -g holdarb /var/lib/hold-arb /dev/shm/hold-arb
install -d -m 755 /opt/hold-arb
install -d -m 750 -o root -g holdarb /etc/hold-arb
for bin in marketd arbd recond notifyd preflight replay authcheck accountcheck privatecheck recoverycheck; do
    install -m 755 "target/release/$bin" "/opt/hold-arb/$bin"
done
install -d -m 2770 -o holdarb-trade -g holdarb /var/lib/hold-arb/shadow
if ! test -e /etc/hold-arb/config.toml; then
    install -m 640 -o root -g holdarb config.example.toml /etc/hold-arb/config.toml
fi
for service in marketd arbd recond notifyd; do
    install -m 644 "deploy/$service.service" "/etc/systemd/system/$service.service"
done
printf '%s\n' 'd /dev/shm/hold-arb 2770 holdarb-feed holdarb -' > /etc/tmpfiles.d/hold-arb.conf
systemctl daemon-reload
printf '%s\n' 'Installed only. Supply feed.env and public account addresses; start shadow services manually.'
