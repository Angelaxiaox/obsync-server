# server/deploy

obsync 的部署模板：systemd、nginx、Caddy、每日备份、失败告警。所有文件都不含真实域名、IP 或令牌；`sync.example.com` 需要自己替换。

## 部署顺序

1. 编译：

   ```bash
   cd server
   CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags "-s -w" -o obsync-linux-amd64 .
   ```

2. 把二进制和本目录传到服务器（下文假设 `/root/obsync-deploy`）。

3. 安装：

   ```bash
   bash /root/obsync-deploy/install.sh /root/obsync-deploy/obsync-linux-amd64
   ```

   安装脚本会：

   - 创建 `obsync` 用户；
   - 创建 `/opt/obsync`、`/var/lib/obsync`（0750）、`/var/backups/obsync`（0700）；
   - 生成 `/etc/obsync/token`（0640 root:obsync），unit 用 `-token-file` 读取；
   - 安装 unit、OnFailure 告警、每日备份 timer、logrotate，启动并做健康检查。

4. 反向代理：用 `nginx-obsync-tls.conf`（改域名和证书路径）或 `Caddyfile`；改完 `nginx -t && systemctl reload nginx`。

5. 以后升级：

   ```bash
   /opt/obsync/deploy-070.sh -c obsync-linux-amd64.sha256 obsync-linux-amd64
   ```

## 清理重复冲突副本（v0.11.5+）

历史上冲突风暴可能留下大量 `笔记 (conflict 设备 时间).md`。**不要**见到 `(conflict …)` 就批量删：内容不同的副本可能是唯一一份改动。

离线清理只处理“内容与主文件完全相同”的副本，内容不同或主文件缺失的会保留：

```bash
sudo systemctl stop obsync

# 先 dry-run，只看数量和样例
sudo -u obsync /opt/obsync/obsync -data /var/lib/obsync -cleanup-conflicts

# 确认后真正立墓碑；客户端下次拉取会删除这些副本
sudo -u obsync /opt/obsync/obsync -data /var/lib/obsync -cleanup-conflicts -cleanup-apply

sudo systemctl start obsync
```

必须先停服务：运行中的进程会把索引缓存在内存里，两个进程同时写同一个库会互相覆盖。

## 文件

| 文件 | 用途 |
|---|---|
| `obsync.service` | 主服务 unit：`-token-file`、`EnvironmentFile=-/etc/obsync/obsync.env`、沙箱与资源限制 |
| `install.sh` | 一键安装 / 升级，可重复执行 |
| `deploy-070.sh` | sha256 校验、备份旧二进制、失败回滚 |
| `obsync-alert.sh` / `obsync-alert@.service` | `OnFailure` 告警，可 POST `ALERT_WEBHOOK` |
| `obsync-alert.env.example` | 告警 / 异地备份 / `KEEP` 配置模板 |
| `obsync-backup.sh` / `.service` / `.timer` | 每日 SQLite 一致性快照 + tar + sha256，保留最近 KEEP 份 |
| `obsync-logrotate.conf` | 轮转 `audit*.jsonl` 和 `vaults/*/history.jsonl` |
| `obsync-admin` | 运维 CLI：overview / audit / events / deleted / restore-deleted，需要 python3 |
| `nginx-obsync-tls.conf` | 80→443、HSTS、限流、反代 `/obsync/` |
| `nginx-obsync.snippet` | 只含 `/obsync/` location，供插入已有站点 |
| `Caddyfile` | Caddy 反代备选（自动 HTTPS） |

## 凭据

- **服务令牌**：只在 `/etc/obsync/token`，由 `install.sh` 生成；`obsync-admin` 默认读它，也可用 `OBSYNC_TOKEN` 覆盖。
- **告警 / 异地备份**：`/etc/obsync-alert.env` 里的 `ALERT_WEBHOOK`、`OFFSITE_CMD`、`KEEP`；该文件不要提交。
- 不要把令牌写进 unit、命令行参数、README 或仓库。

## 与 Go flag 的对应

unit 里用到的参数需要服务端支持：

- `-token-file`：从文件读令牌（必需；unit 不再用 `-token`）
- `-max-file-mb 64`：与 nginx `client_max_body_size 64m` 对齐
- `-addr`、`-data`、`-gc-days`、`-base-days`、`-min-free-mb`、`-audit-days`、`-backup-dir`、`-bulk-delete-limit`、`-bulk-delete-window`；`-cleanup-conflicts` / `-cleanup-apply` 是离线维护命令，不写进 unit
- `-no-auth` 只用于本机调试，unit 不使用

## 权限

- `/etc/obsync/token`：0640 root:obsync，服务进程只读。
- `/var/lib/obsync`：0750 obsync:obsync，只有服务与同组可读。
- `/var/backups/obsync`：0700 obsync:obsync，备份 unit 以 obsync 运行。
- unit 本身 0644 即可，里面没有秘密。
