# obsync-server

Obsidian 同步服务端，当前版本 **1.0.0**。每台设备把改动和上次的 `base_rev` 交给服务端，服务端合并后返回新的 `rev`；客户端不比较时钟，也不互相覆盖。

1.0.0 是源码结构调整：把原来的 `store.go` 拆开，并补了 HTTP / 多设备表征测试。同步行为、协议、存储格式和 HTTP 接口与拆分前相同。

## 特性

- **服务端裁决**：客户端上传 `base_rev + changes + blobs`，服务端计算合并基准并写回新 `rev`。
- **三方合并**：`git merge-file --diff3`；相邻行冲突生成两份，失败也不静默覆盖。
- **增量同步**：`rev` 游标 + `sha256` 内容寻址；分块上传、断点续传，只拉变化。
- **删除保护**：墓碑、批量删除闸门、版本历史；索引未加载全时先核对文件系统。
- **存储**：SQLite WAL（`rev` / 文件索引 / 墓碑）、`sha256` blob 存储、每日备份。
- **安全**：HTTPS / TLS、服务令牌与设备令牌、速率限制、审计日志、失败关闭。
- **管理面板**：`/v1/admin/ui`，查看 vault、审计、删除记录、恢复版本。

## 源码结构（1.0）

全部 Go 代码都在 `server/`，同一个 `package main`。1.0 把原先集中在 `store.go` 里的写入路径拆成四个文件，函数体未改：

```text
server/
  main.go                 启动、命令行参数、优雅停机
  api.go                  HTTP 路由、鉴权、限流、/v1/* 接口（含 serverVersion）
  merge.go                git merge-file 三方合并
  upload.go               分块上传
  tokens.go / devices.go  设备令牌
  admin.go / admin_ui.*   管理面板
  audit.go                HTTP 审计
  plugin.go               插件包热更新
  cleanup_conflicts.go    离线清理内容与主文件完全相同的冲突副本
  store.go                Vault 类型、加载/保存、blob、路径规范化、索引查询
  store_put.go            PutFile / PutFileFromPath / PutDir / Rename / Restore
  store_merge.go          冲突命名、Resolve、重复冲突副本清理
  store_tombstone.go      Delete、墓碑保护、GC
  store_db.go             SQLite 索引（heads / versions / events）
  *_test.go               单元测试与 HTTP / 多设备表征测试
server/deploy/            systemd / nginx / Caddy / 备份 / 告警模板
```

`store.go` 仍负责库的生命周期和只读查询；真正改索引的写入拆到：

| 文件 | 职责 |
|---|---|
| `store_put.go` | 文件/目录写入、改名、从墓碑或历史恢复 |
| `store_merge.go` | 冲突副本命名与 `Resolve`、离线清理入口 |
| `store_tombstone.go` | 删除、墓碑守卫、最近删除列表、GC |

`store_merge.go` 处理冲突副本路径；`merge.go` 才是调用 `git merge-file` 的文本三方合并。两者不要混。

## 构建

```bash
cd server
CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o obsync .
```

交叉编译：

```bash
CGO_ENABLED=0 GOOS=linux   GOARCH=amd64 go build -trimpath -ldflags "-s -w" -o obsync-linux-amd64 .
CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build -trimpath -ldflags "-s -w" -o obsync-windows-amd64.exe .
```

## 运行

```bash
./obsync \
  -addr 127.0.0.1:8787 \
  -data /var/lib/obsync \
  -token-file /etc/obsync/token \
  -gc-days 30 \
  -base-days 90 \
  -min-free-mb 500 \
  -audit-days 90 \
  -backup-dir /var/backups/obsync
```

首次启动必须提供 `-token-file` 或 `-token`；空令牌会拒绝启动。生产环境建议用 `-token-file`，避免令牌出现在进程参数里。

主要参数：

| 参数 | 说明 |
|---|---|
| `-addr` | 监听地址，默认 `:8787` |
| `-data` | 数据目录，默认 `./data` |
| `-token-file` | 从文件读取访问令牌（推荐） |
| `-token` | 直接指定令牌（不推荐） |
| `-gc-days` | 墓碑保留天数 |
| `-base-days` | 历史版本 / 合并基准 blob 保留天数 |
| `-max-file-mb` | 单文件上限，默认 64MB |
| `-min-free-mb` | 磁盘剩余低于该值时拒绝写入 |
| `-rate-limit` | 每 IP 每分钟请求上限，默认 6000 |
| `-bulk-delete-limit` / `-bulk-delete-window` | 批量删除保护 |
| `-audit-days` | HTTP 审计记录保留天数 |
| `-backup-dir` | 备份目录，供运维面板显示 |

## API

```text
POST /v1/sync                 { base_rev, changes[], device }
GET  /v1/changes?since=rev    增量 changes + tombstones
POST /v1/upload/init          分块上传初始化
POST /v1/upload/chunk         上传分块
POST /v1/upload/finish        校验 sha256 并落盘
GET  /v1/blob?sha256=...      读取 blob
GET  /v1/manifest             文件索引
POST /v1/path-status          按路径批量查询 live / deleted / absent（只读）
POST /v1/tokens               创建 / 管理设备令牌
GET  /v1/tokens               设备与令牌列表
GET  /v1/admin/*              审计、概览、恢复、删除记录
```

## 部署

`server/deploy/` 里是 systemd、nginx、Caddy、备份和告警模板，全部使用占位域名，不含真实令牌。

最短流程：

```bash
# 1. 编译 linux 二进制并上传
scp obsync-linux-amd64 root@<服务器>:/root/

# 2. 安装（创建 obsync 用户、数据目录、token 文件、unit、备份 timer）
ssh root@<服务器> 'bash /root/install.sh /root/obsync-linux-amd64'

# 3. 配反向代理（nginx 或 Caddy）
# 4. 检查
curl -H "X-Sync-Token: <令牌>" https://<域名>/obsync/v1/health
```

升级用 `server/deploy/deploy-070.sh`：先校验 sha256，备份旧二进制，失败自动回滚。

## 安全说明

- 传输层用 HTTPS / TLS；TLS 1.3 下常见协商 `TLS_AES_256_GCM_SHA384`。
- 这里不做端到端加密：服务端要读明文才能做三方合并。以后如果要做，得改成客户端合并，是另一套架构。
- 令牌文件权限建议 `0640 root:obsync`；数据目录 `0750 obsync:obsync`；备份目录 `0700`。
- 默认拒绝空令牌启动，审计与限流默认开启。

## 配套插件

客户端插件：<https://github.com/Angelaxiaox/obsidian-cloud-merge-sync>

## License

MIT
