#!/usr/bin/env bash
# Linux systemd installer for KVStore Enterprise (do not execute on Windows).
set -euo pipefail

if [[ "${EUID}" -ne 0 ]]; then
  echo "Run as root (sudo) on a systemd Linux host." >&2
  exit 1
fi

id -u kvstore >/dev/null 2>&1 || useradd --system --home-dir /var/lib/kvstore --shell /usr/sbin/nologin kvstore
mkdir -p /etc/kvstore /var/lib/kvstore/controlplane/backups /var/lib/kvstore/gateway /var/lib/kvstore/node-1
chown -R kvstore:kvstore /var/lib/kvstore
chmod 0750 /etc/kvstore

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
install -m 0644 "${SCRIPT_DIR}/kvnode@.service" /etc/systemd/system/kvnode@.service
install -m 0644 "${SCRIPT_DIR}/kvgateway.service" /etc/systemd/system/kvgateway.service
install -m 0644 "${SCRIPT_DIR}/kvcontrol.service" /etc/systemd/system/kvcontrol.service
if [[ ! -f /etc/kvstore/kvcontrol.env ]]; then
  install -m 0600 -o kvstore -g kvstore "${SCRIPT_DIR}/kvcontrol.env.example" /etc/kvstore/kvcontrol.env
fi

systemctl daemon-reload
echo "Installed KVStore systemd units. Edit /etc/kvstore/*.env and enable services with systemctl enable --now."
