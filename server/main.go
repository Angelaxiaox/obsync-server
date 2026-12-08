package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

func main() {
	addr := flag.String("addr", ":8787", "监听地址")
	data := flag.String("data", "./data", "数据目录")
	token := flag.String("token", "", "访问令牌（不推荐，令牌会出现在进程参数里）；留空且没给 -token-file 时拒绝启动")
	tokenFile := flag.String("token-file", "", "从文件读取访问令牌（推荐；文件应为 0600）")
	noAuth := flag.Bool("no-auth", false, "显式关闭鉴权（仅本机调试；默认拒绝空令牌启动）")
	gcDays := flag.Int("gc-days", 0, "墓碑（最近删除）保留天数，0 表示不自动清理")
	baseDays := flag.Int("base-days", 90, "历史版本与合并基准 blob 保留天数，实际取 max(gc-days, base-days)")
	maxFileMB := flag.Int("max-file-mb", 64, "单文件大小上限（MB），0 按 64MB 处理")
	minFreeMB := flag.Int("min-free-mb", 500, "磁盘剩余低于这个值就拒绝写入，0 表示不检查")
	rateLimit := flag.Int("rate-limit", 6000, "每 IP 每分钟请求上限，0 表示不限制")
	bulkDeleteLimit := flag.Int("bulk-delete-limit", 100, "同一设备/IP 在窗口内最多删除多少个条目，0 表示不限制")
	bulkDeleteWindow := flag.Int("bulk-delete-window", 10, "批量删除保护窗口（秒）")
	auditDays := flag.Int("audit-days", 90, "HTTP 审计记录保留天数，0 表示不自动清理")
	backupDir := flag.String("backup-dir", "/var/backups/obsync", "备份目录，用于运维面板显示最近备份")
	allowConfigPaths := flag.Bool("allow-config-paths", false, "允许同步 .obsidian/、.trash/ 等配置目录（默认禁止，避免把插件 data.json 里的令牌当笔记传上来）")
	cleanupConflicts := flag.Bool("cleanup-conflicts", false, "离线清理内容与主文件完全相同的冲突副本，然后退出（请先停服务）")
	cleanupApply := flag.Bool("cleanup-apply", false, "配合 -cleanup-conflicts：真正立墓碑；不加只做 dry-run")
	flag.Parse()

	if *cleanupConflicts {
		abs, err := filepath.Abs(*data)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println("注意：请先停止 obsync 服务，避免和运行中的进程同时写索引。")
		runCleanupConflicts(abs, *cleanupApply)
		return
	}

	// 令牌：优先 -token-file；空令牌不再默认放行，必须显式 -no-auth。
	tok := strings.TrimSpace(*token)
	if *tokenFile != "" {
		b, err := os.ReadFile(*tokenFile)
		if err != nil {
			log.Fatalf("读取令牌文件失败 %s: %v", *tokenFile, err)
		}
		tok = strings.TrimSpace(string(b))
		if tok == "" {
			log.Fatalf("令牌文件 %s 是空的", *tokenFile)
		}
		log.Printf("已从 %s 读取访问令牌", *tokenFile)
	}
	if tok == "" && !*noAuth {
		log.Fatalf("拒绝启动：没有配置访问令牌。请用 -token-file /etc/obsync/token 或 -token 指定；仅本机调试可加 -no-auth")
	}

	abs, err := filepath.Abs(*data)
	if err != nil {
		log.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(abs, "vaults"), 0o750); err != nil {
		log.Fatal(err)
	}

	s := NewServer(abs, tok)
	s.noAuth = *noAuth
	s.allowConfigPaths = *allowConfigPaths
	s.minFree = int64(*minFreeMB) << 20
	s.maxFile = int64(*maxFileMB) << 20
	if s.maxFile <= 0 {
		s.maxFile = 64 << 20
	}
	s.gcDays = *gcDays
	s.baseDays = *baseDays
	s.rateLimit = *rateLimit
	s.bulkDeleteLimit = *bulkDeleteLimit
	s.bulkDeleteWindow = int64(*bulkDeleteWindow)
	if s.bulkDeleteWindow <= 0 {
		s.bulkDeleteWindow = 10
	}
	s.backupDir = *backupDir
	if a, err := OpenAudit(abs, *auditDays); err != nil {
		log.Printf("审计库打开失败（不影响同步，仅运维记录缺失）: %v", err)
	} else {
		s.audit = a
		defer a.Close()
	}
	log.Printf("obsync %s listening on %s, data=%s, auth=%v, no_auth=%v, min_free=%dMB, max_file=%dMB, gc=%dd/base=%dd, rate=%d/min, bulk_delete=%d/%ds, audit=%dd, config_paths=%v",
		serverVersion, *addr, abs, tok != "", *noAuth, *minFreeMB, *maxFileMB, *gcDays, *baseDays, *rateLimit, *bulkDeleteLimit, *bulkDeleteWindow, *auditDays, *allowConfigPaths)

	if *gcDays > 0 {
		go func() {
			s.runGC(*gcDays)
			t := time.NewTicker(24 * time.Hour)
			defer t.Stop()
			for range t.C {
				s.runGC(*gcDays)
			}
		}()
	}

	// 半截分块上传的清理与 gc-days 无关：即使不跑历史 GC，也要清掉过期会话，
	// 否则 .uploads 会一直涨到把磁盘吃满。
	go func() {
		t := time.NewTicker(time.Hour)
		defer t.Stop()
		for range t.C {
			if n := s.cleanupUploadsAll(); n > 0 {
				log.Printf("清理过期分块上传会话 %d 个", n)
			}
		}
	}()

	if s.audit != nil && *auditDays > 0 {
		go func() {
			t := time.NewTicker(24 * time.Hour)
			defer t.Stop()
			for range t.C {
				if n, err := s.audit.Prune(*auditDays); err != nil {
					log.Printf("audit prune: %v", err)
				} else if n > 0 {
					log.Printf("audit prune: 删除 %d 条超过 %d 天的记录", n, *auditDays)
				}
			}
		}()
	}

	srv := &http.Server{
		Addr:              *addr,
		Handler:           s,
		ReadHeaderTimeout: 15 * time.Second,
		// 慢速 body 是常见的拖连接手法；长轮询最多 30 秒，300 秒足够上传与下载。
		ReadTimeout:  120 * time.Second,
		WriteTimeout: 300 * time.Second,
		IdleTimeout:  120 * time.Second,
	}

	// 优雅停机：systemctl restart 时给在途请求 20 秒排空，而不是硬切
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		<-stop
		log.Printf("收到退出信号，等待在途请求结束…")
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()

	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
	log.Printf("obsync 已停止")
}
