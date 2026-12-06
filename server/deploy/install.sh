#!/usr/bin/env bash
# 一键部署 / 升级 obsync。可重复执行。
# 用法：
#   ./install.sh /path/to/obsync-linux-amd64 [token]
#   不传 token 时沿用 /etc/obsync/token，不存在则随机生成。
# 前提：root、systemd、curl；本目录下带 obsync.service / obsync-alert* / obsync-backup* 等部署件。
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BIN_SRC="${1:?用法: install.sh <二进制路径> [token]}"
TOKEN_ARG="${2:-}"

OPT_DIR=/opt/obsync
DATA_DIR=/var/lib/obsync
BACKUP_DIR=/var/backups/obsync
TOKEN_DIR=/etc/obsync
TOKEN_FILE=$TOKEN_DIR/token
ALERT_ENV=/etc/obsync-alert.env
UNIT_DIR=/etc/systemd/system

log() { printf '%s\n' "$*"; }
warn() { printf '警告: %s\n' "$*" >&2; }
die() { printf '错误: %s\n' "$*" >&2; exit 1; }

[ "$(id -u)" -eq 0 ] || die "需要 root 执行"
[ -f "$BIN_SRC" ] || die "找不到二进制: $BIN_SRC"
for f in obsync.service obsync-alert.sh obsync-alert@.service; do
  [ -f "$SCRIPT_DIR/$f" ] || die "缺少部署件: $SCRIPT_DIR/$f"
done

# 1. 用户与目录。
#    data 0750 obsync:obsync；备份目录 0700 且归 obsync，因为 obsync-backup.service
#    以 obsync 用户运行（否则读不到 data、写不进备份目录）。
if ! id obsync >/dev/null 2>&1; then
  useradd -r -s /usr/sbin/nologin obsync
fi
install -d -m 0755 -o root -g root "$OPT_DIR"
install -d -m 0750 -o obsync -g obsync "$DATA_DIR"
install -d -m 0700 -o obsync -g obsync "$BACKUP_DIR"

# 2. 令牌文件：0640 root:obsync（root 写、obsync 组只读）。
#    User=obsync 必须能读；纯 0600 且属主 root 会让服务启动失败。绝不出现在 argv/日志。
umask 077
install -d -m 0750 -o root -g obsync "$TOKEN_DIR"
if [ -n "$TOKEN_ARG" ]; then
  printf '%s\n' "$TOKEN_ARG" > "$TOKEN_FILE"
  log "已把命令行传入的令牌写入 $TOKEN_FILE"
elif [ -s "$TOKEN_FILE" ]; then
  log "沿用已有令牌: $TOKEN_FILE"
elif [ -f "$UNIT_DIR/obsync.service" ]; then
  # 从旧 unit 的 -token 迁移，避免升级后所有客户端令牌失效。
  token="$(awk '/^ExecStart=/{for (i = 1; i < NF; i++) if ($i == "-token") { print $(i + 1); exit }}' \
    "$UNIT_DIR/obsync.service" 2>/dev/null || true)"
  if [ -n "$token" ]; then
    printf '%s\n' "$token" > "$TOKEN_FILE"
    log "已从旧 unit 迁移令牌到 $TOKEN_FILE"
  fi
fi
if [ ! -s "$TOKEN_FILE" ]; then
  if command -v openssl >/dev/null 2>&1; then
    token="$(openssl rand -hex 16)"
  else
    # 不用 `head | tr`：pipefail 下 head 先退出会让 tr 收到 SIGPIPE。
    token="$(head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n')"
  fi
  [ -n "$token" ] || die "生成随机令牌失败"
  printf '%s\n' "$token" > "$TOKEN_FILE"
  log "已生成新令牌: $TOKEN_FILE（内容不打印）"
fi
chown root:obsync "$TOKEN_FILE"
chmod 0640 "$TOKEN_FILE"

# 3. 二进制。
install -m 0755 -o root -g root "$BIN_SRC" "$OPT_DIR/obsync"

# 4. systemd unit、告警链路、备份、运维 CLI、日志轮转。
install -m 0644 "$SCRIPT_DIR/obsync.service" "$UNIT_DIR/obsync.service"
install -m 0644 "$SCRIPT_DIR/obsync-alert@.service" "$UNIT_DIR/obsync-alert@.service"
install -m 0755 "$SCRIPT_DIR/obsync-alert.sh" /usr/local/bin/obsync-alert.sh
if [ ! -f "$ALERT_ENV" ]; then
  # 0640 root:obsync：obsync-alert.sh 以 root 运行，备份脚本以 obsync 运行，两者都要能读。
  install -m 0640 -o root -g obsync "$SCRIPT_DIR/obsync-alert.env.example" "$ALERT_ENV"
  log "已放置告警/异地备份配置模板: $ALERT_ENV"
else
  # 旧部署可能是 0600 root:root，obsync 用户读不到；统一修成 0640 root:obsync。
  chown root:obsync "$ALERT_ENV"
  chmod 0640 "$ALERT_ENV"
fi
if [ -f "$SCRIPT_DIR/obsync-admin" ]; then
  install -m 0755 "$SCRIPT_DIR/obsync-admin" /usr/local/bin/obsync-admin
fi

if [ -f "$SCRIPT_DIR/obsync-backup.sh" ]; then
  install -m 0755 "$SCRIPT_DIR/obsync-backup.sh" /usr/local/bin/obsync-backup.sh
  install -m 0644 "$SCRIPT_DIR/obsync-backup.service" "$UNIT_DIR/obsync-backup.service"
  install -m 0644 "$SCRIPT_DIR/obsync-backup.timer" "$UNIT_DIR/obsync-backup.timer"
else
  warn "未找到 obsync-backup.sh，跳过备份安装"
fi

if [ -f "$SCRIPT_DIR/obsync-logrotate.conf" ] && [ -d /etc/logrotate.d ]; then
  install -m 0644 "$SCRIPT_DIR/obsync-logrotate.conf" /etc/logrotate.d/obsync
fi

systemctl daemon-reload

# 5. 告警链路自检：故意触发一次 alert 单元（没配 webhook 时只写 journal）。
#    失败只警告，不影响主服务。
if systemctl start obsync-alert@obsync.service; then
  log "告警链路自检: OK"
else
  warn "obsync-alert@obsync.service 自检失败；OnFailure 可能不会发出告警，请检查 /usr/local/bin/obsync-alert.sh 与 $ALERT_ENV"
fi

# 6. 启动服务与备份定时器。
systemctl enable obsync >/dev/null
systemctl restart obsync
if [ -f "$SCRIPT_DIR/obsync-backup.timer" ]; then
  systemctl enable --now obsync-backup.timer
fi
sleep 1

echo "--- 状态 ---"
systemctl is-active obsync || true
if command -v curl >/dev/null 2>&1; then
  token="$(cat "$TOKEN_FILE")"
  if curl -fsS --max-time 5 -H "X-Sync-Token: $token" http://127.0.0.1:8787/v1/health >/dev/null; then
    echo "健康检查: OK"
  else
    warn "健康检查失败：看 journalctl -u obsync -n 50 --no-pager"
  fi
fi
echo "令牌文件: $TOKEN_FILE（0640 root:obsync，内容不打印）"
