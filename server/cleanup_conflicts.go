package main

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
)

// runCleanupConflicts 是离线维护命令：只处理“内容与主文件完全相同”的冲突副本。
// 运行前必须先停掉 obsync，避免运行中的进程和本命令同时写同一个索引。
func runCleanupConflicts(dataDir string, apply bool) {
	vaultsDir := filepath.Join(dataDir, "vaults")
	entries, err := os.ReadDir(vaultsDir)
	if err != nil {
		log.Fatalf("读取数据目录失败 %s: %v", vaultsDir, err)
	}
	totalFound, totalRemoved, totalKept := 0, 0, 0
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		dir := filepath.Join(vaultsDir, e.Name())
		v, err := LoadVault(dir)
		if err != nil {
			log.Printf("vault %s 打开失败: %v", e.Name(), err)
			continue
		}
		found, removed, kept, samples, err := v.CleanupExactConflictCopies("cleanup-conflicts", apply)
		if v.db != nil {
			v.db.close()
		}
		if err != nil {
			log.Printf("vault %s 保存失败: %v", e.Name(), err)
			continue
		}
		totalFound += found
		totalRemoved += removed
		totalKept += kept
		fmt.Printf("vault %-24s 完全重复 %d，保留 %d\n", e.Name(), found, kept)
		for _, s := range samples {
			fmt.Printf("  - %s\n", s)
		}
	}
	if apply {
		fmt.Printf("已为 %d 个完全重复的冲突副本立墓碑；保留 %d 个内容不同/主文件缺失的副本。\n", totalRemoved, totalKept)
	} else {
		fmt.Printf("dry-run：找到 %d 个完全重复的冲突副本，保留 %d 个；未修改。确认后加 -cleanup-apply。\n", totalFound, totalKept)
	}
}
