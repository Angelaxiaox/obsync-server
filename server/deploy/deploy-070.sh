#!/usr/bin/env bash
# 升级 obsync 二进制：sha256 校验 → 备份旧文件 → 替换 → 重启 → 健康检查，失败自动回滚。
#
# 用法：
#   deploy-070.sh /root/obsync-linux-amd64 <sha256>
#   deploy-070.sh -c /root/obsync-linux-amd64.sha256 /root/obsync-linux-amd64
#   deploy-070.sh -c /root/obsync-linux-amd64.sha256      # 默认用 /opt/obsync/obsync.new
#
# 前提：先跑过 install.sh（/etc/obsync/token 与 unit 里的 -token-file 已就位），root 执行。
set -euo pipefail

DIR=/opt/obsync
BIN=$DIR/obsync
TOKEN_FILE=/etc/obsync/token
UNIT=/etc/systemd/system/obsync.service
SRC_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

die() { printf '错误: %s\n' "$*" >&2; exit 1; }
log() { printf '%s\n' "$*"; }

SHA_FILE=""
while getopts ":c:" opt; do
  case "$opt" in
    c) SHA_FILE=$OPTARG ;;
    *) die "用法: $0 [-c sha256文件] <新二进制> [sha256]" ;;
  esac
done
shift $((OPTIND - 1))

NEW_BIN="${1:-$DIR/obsync.new}"
EXPECTED="${2:-}"

if [ -n "$SHA_FILE" ]; then
  [ -r "$SHA_FILE" ] || die "读不到校验文件: $SHA_FILE"
  read -r EXPECTED _ < "$SHA_FILE"
fi
[ -n "$EXPECTED" ] || die "需要 sha256：传第二个参数，或用 -c 指定 .sha256 文件"
EXPECTED="$(printf '%s' "$EXPECTED" | tr 'A-F' 'a-f')"
[ -f "$NEW_BIN" ] || die "找不到新二进制: $NEW_BIN"
[ -r "$TOKEN_FILE" ] || die "缺少 $TOKEN_FILE：先跑 install.sh"
[ -f "$UNIT" ] || die "缺少 $UNIT：先跑 install.sh"

ACTUAL="$(sha256sum "$NEW_BIN" | awk '{print $1}')"
[ "$ACTUAL" = "$EXPECTED" ] || die "sha256 不匹配：期望 $EXPECTED，实际 $ACTUAL"
log "sha256 OK: $ACTUAL"

if systemctl is-active --quiet obsync; then
  log "obsync 正在运行，继续替换"
else
  log "提示: obsync 当前未运行，替换后直接启动"
fi

# 1. 保留旧二进制（带时间戳），用于失败回滚。
BAK=""
if [ -x "$BIN" ]; then
  BAK="$DIR/obsync.bak-$(date +%s)"
  cp -a "$BIN" "$BAK" || die "备份旧二进制失败"
  log "旧二进制已备份: $BAK"
fi

# 2. 补 unit 的磁盘水位参数（幂等），然后 daemon-reload。
if ! grep -q 'min-free-mb' "$UNIT"; then
  sed -i 's|-gc-days 30|-gc-days 30 -min-free-mb 500|' "$UNIT"
fi
grep -q 'min-free-mb' "$UNIT" || die "unit 里没有 min-free-mb，sed 未命中，请人工检查 $UNIT"
systemctl daemon-reload

# 3. 安装每日备份（缺文件直接失败，不再静默跳过）。
for f in obsync-backup.sh obsync-backup.service obsync-backup.timer; do
  [ -f "$SRC_DIR/$f" ] || die "缺少部署件: $SRC_DIR/$f"
done
install -m 0755 "$SRC_DIR/obsync-backup.sh" /usr/local/bin/obsync-backup.sh
install -m 0644 "$SRC_DIR/obsync-backup.service" /etc/systemd/system/obsync-backup.service
install -m 0644 "$SRC_DIR/obsync-backup.timer" /etc/systemd/system/obsync-backup.timer
systemctl daemon-reload
systemctl enable --now obsync-backup.timer
systemctl list-timers obsync-backup.timer --no-pager | sed -n '1,3p'

# 4. 替换并重启。
install -m 0755 "$NEW_BIN" "$BIN"
if ! systemctl restart obsync; then
  # 不在这里 set -e 退出：让下面的健康检查统一走回滚逻辑。
  echo "systemctl restart obsync 失败，继续做健康检查并回滚" >&2
fi

health() {
  command -v curl >/dev/null 2>&1 || return 1
  curl -fsS --max-time 5 -H "X-Sync-Token: $(cat "$TOKEN_FILE")" \
    http://127.0.0.1:8787/v1/health >/dev/null
}

ok=0
for _ in 1 2 3 4 5 6; do
  sleep 1
  if systemctl is-active --quiet obsync && health; then
    ok=1
    break
  fi
done

if [ "$ok" -ne 1 ]; then
  echo "新版本启动/健康检查失败，开始回滚" >&2
  if ! journalctl -u obsync -n 20 --no-pager >&2; then
    echo "（journalctl 不可用，跳过日志）" >&2
  fi
  if [ -n "$BAK" ]; then
    install -m 0755 "$BAK" "$BIN"
    if systemctl restart obsync; then
      echo "已回滚到 $BAK" >&2
    else
      echo "回滚后仍未能启动，请人工介入" >&2
    fi
  else
    echo "没有可回滚的旧二进制" >&2
  fi
  exit 1
fi

echo "部署 OK: $(systemctl show -p ActiveState --value obsync) / health 通过"
