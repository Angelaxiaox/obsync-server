#!/usr/bin/env bash
# systemd OnFailure 告警：把失败的 unit 名发到 ALERT_WEBHOOK。
set -u
ALERT_WEBHOOK="${ALERT_WEBHOOK:-}"
if [ -f /etc/obsync-alert.env ]; then
  . /etc/obsync-alert.env
fi
unit="${1:-unknown}"
msg="obsync systemd unit failed: $unit on $(hostname)"
logger -t obsync "$msg" 2>/dev/null || true
if [ -n "${ALERT_WEBHOOK:-}" ]; then
  curl -fsS --max-time 8 -H 'Content-Type: application/json' \
    -d "{\"text\":$(python3 -c 'import json,sys; print(json.dumps(sys.argv[1]))' "$msg")}" \
    "$ALERT_WEBHOOK" >/dev/null 2>&1 || true
fi
