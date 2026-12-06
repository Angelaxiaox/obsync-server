#!/usr/bin/env bash
# 每日备份：对 SQLite 做一致性快照，再打包 /var/lib/obsync，保留最近 KEEP 份。
#
# 关键点：
#  - 不直接 tar 正在写的 state.db / audit.db（WAL 模式下可能不一致），
#    先硬链接整棵树，再对每个 db 用 sqlite3 backup API 生成一致快照
#  - 备份目录 0700、文件 umask 077；unit 以 obsync 用户运行
#  - 打包后做 sha256 + tar 完整性校验；失败会走 ALERT_WEBHOOK
#  - KEEP 必须是 >=2 的整数，避免只剩一份时下一次备份把它删掉
#  - tar 失败时区分“GC/上传清理并发删文件”的可重试情况，日志里明确写出来
#  - OFFSITE_CMD 可选，例如：
#    OFFSITE_CMD='rclone copy "$OUT" remote:obsync-backup && rclone copy "$OUT_SHA" remote:obsync-backup'
#
# 安装：
#   install -m 755 obsync-backup.sh /usr/local/bin/obsync-backup.sh
#   install -m 644 obsync-backup.service /etc/systemd/system/
#   systemctl daemon-reload && systemctl enable --now obsync-backup.timer
set -euo pipefail

umask 077

DATA_DIR="${DATA_DIR:-/var/lib/obsync}"
BACKUP_DIR="${BACKUP_DIR:-/var/backups/obsync}"
KEEP="${KEEP:-7}"
ALERT_WEBHOOK="${ALERT_WEBHOOK:-}"

# 可选的环境文件，放 ALERT_WEBHOOK / OFFSITE_CMD / KEEP。
# 备份以 obsync 运行，所以该文件需要 0640 root:obsync（install.sh 会这样装）。
if [ -r /etc/obsync-alert.env ]; then
  # shellcheck disable=SC1091
  . /etc/obsync-alert.env
fi

notify() {
  local msg="$1"
  echo "$msg" >&2
  if [ -n "${ALERT_WEBHOOK:-}" ]; then
    curl -fsS --max-time 8 -H 'Content-Type: application/json' \
      -d "{\"text\":$(python3 -c 'import json,sys; print(json.dumps(sys.argv[1]))' "$msg")}" \
      "$ALERT_WEBHOOK" >/dev/null 2>&1 || true
  fi
}

fail() {
  notify "obsync backup failed: $1"
  exit 1
}

# KEEP 校验要在任何删除逻辑之前做。
case "$KEEP" in
  '' | *[!0-9]*) fail "KEEP 必须是正整数，当前: '$KEEP'" ;;
esac
[ "$KEEP" -ge 2 ] || fail "KEEP 必须 >= 2，当前: $KEEP"

STAMP="$(date +%Y%m%d-%H%M)"
OUT="$BACKUP_DIR/obsync-$STAMP.tar.gz"

if ! install -d -m 0700 "$BACKUP_DIR" 2>/dev/null; then
  mkdir -p "$BACKUP_DIR" || fail "创建备份目录 $BACKUP_DIR"
fi
chmod 0700 "$BACKUP_DIR" || fail "设置 $BACKUP_DIR 权限 0700"
[ -w "$BACKUP_DIR" ] || fail "备份目录不可写: $BACKUP_DIR（确认以 obsync 运行且属主正确）"
[ -r "$DATA_DIR" ] || fail "数据目录不可读: $DATA_DIR"

STAGE="$(mktemp -d "$BACKUP_DIR/.stage-XXXXXX")"
TAR_ERR="$(mktemp "${TMPDIR:-/tmp}/obsync-tar.XXXXXX")"

cleanup() {
  rm -rf "$STAGE"
  rm -f "$TAR_ERR"
}
trap cleanup EXIT

# 1. 硬链接复制整棵树（同一文件系统几乎零成本），再剔除正在写的数据库文件。
if ! cp -al "$DATA_DIR"/. "$STAGE"/ 2>/dev/null; then
  # 跨文件系统/不支持硬链接时退回普通复制
  rm -rf "$STAGE"
  mkdir -p "$STAGE"
  cp -a "$DATA_DIR"/. "$STAGE"/ || fail "copy data dir"
fi
find "$STAGE" -type f \( \
  -name 'state.db' -o -name 'state.db-wal' -o -name 'state.db-shm' \
  -o -name 'audit.db' -o -name 'audit.db-wal' -o -name 'audit.db-shm' \
  \) -delete

# 2. 对 audit.db 与每个 vault 的 state.db 做 SQLite 一致性备份。
python3 - "$DATA_DIR" "$STAGE" <<'PY' || fail "sqlite snapshot"
import os
import sqlite3
import sys

src_root, dst_root = sys.argv[1], sys.argv[2]
count = 0


def snapshot(src_dir, name):
    rel = os.path.relpath(src_dir, src_root)
    dst_dir = os.path.join(dst_root, rel)
    os.makedirs(dst_dir, exist_ok=True)
    src_path = os.path.join(src_dir, name)
    dst_path = os.path.join(dst_dir, name)
    src = sqlite3.connect(src_path)
    out = sqlite3.connect(dst_path)
    try:
        src.backup(out)
        # 顺手做一次完整性检查，坏库不要带进备份
        ok = out.execute("PRAGMA quick_check").fetchone()[0]
        if ok != "ok":
            raise RuntimeError(f"quick_check failed for {src_path}: {ok}")
    finally:
        out.close()
        src.close()


# 审计库在数据根目录；各仓库的 state.db 在 vaults/*/ 下。
if os.path.isfile(os.path.join(src_root, "audit.db")):
    snapshot(src_root, "audit.db")

for dirpath, _dirs, files in os.walk(src_root):
    if "state.db" in files:
        snapshot(dirpath, "state.db")
        count += 1

print(f"sqlite snapshots: {count} state.db")
PY

# 3. 打包并校验。
if ! tar --warning=no-file-changed -czf "$OUT" -C "$STAGE" . 2>"$TAR_ERR"; then
  detail="$(head -n 3 "$TAR_ERR" | tr '\n' ' ')"
  if grep -qE 'file changed as we read it|Cannot stat|No such file or directory' "$TAR_ERR"; then
    # GC 或过期上传清理可能正好删掉硬链接树里的文件；这类失败重跑通常就能过。
    fail "tar（可能与 GC/上传清理并发，可重试）: $detail"
  fi
  fail "tar: $detail"
fi
gzip -t "$OUT" || fail "gzip test"
tar -tzf "$OUT" >/dev/null || fail "tar list"
sha256sum "$OUT" > "$OUT.sha256"
SIZE=$(stat -c %s "$OUT")
[ "$SIZE" -gt 256 ] || fail "backup too small: $SIZE bytes"

# 4. 可选异地备份。OUT / OUT_SHA 通过环境变量传给命令，便于写 rclone/restic/scp。
if [ -n "${OFFSITE_CMD:-}" ]; then
  OUT="$OUT" OUT_SHA="$OUT.sha256" bash -c "$OFFSITE_CMD" || fail "offsite command"
fi

echo "backup ok: $OUT ($((SIZE / 1024 / 1024)) MB)"

# 5. 只留最近 KEEP 份（按修改时间）。用 || true 兜住“还没有旧备份”时 ls 的非零退出。
old="$(
  ls -1t "$BACKUP_DIR"/obsync-*.tar.gz 2>/dev/null | tail -n +$((KEEP + 1)) || true
)"
if [ -n "$old" ]; then
  while IFS= read -r f; do
    [ -n "$f" ] || continue
    rm -f "$f" "$f.sha256"
    echo "removed old backup: $f"
  done <<< "$old"
fi
