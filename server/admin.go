package main

import (
	"crypto/subtle"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

func (s *Server) adminOK(r *http.Request) bool {
	if s.token == "" {
		return false
	}
	tok := r.Header.Get("X-Sync-Token")
	return subtle.ConstantTimeCompare([]byte(tok), []byte(s.token)) == 1
}

func (s *Server) requireAdmin(w http.ResponseWriter, r *http.Request) bool {
	if !s.adminOK(r) {
		fail(w, http.StatusUnauthorized, "需要管理令牌（服务端 -token）")
		return false
	}
	return true
}

func (s *Server) backupStatus() map[string]any {
	out := map[string]any{"dir": s.backupDir}
	ents, err := os.ReadDir(s.backupDir)
	if err != nil {
		out["error"] = err.Error()
		return out
	}
	var latest os.FileInfo
	var latestName string
	for _, e := range ents {
		if e.IsDir() || !strings.HasPrefix(e.Name(), "obsync-") || !strings.HasSuffix(e.Name(), ".tar.gz") {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue
		}
		if latest == nil || info.ModTime().After(latest.ModTime()) {
			latest, latestName = info, e.Name()
		}
	}
	if latest == nil {
		out["error"] = "没有找到 obsync-*.tar.gz"
		return out
	}
	out["latest"] = latestName
	out["size_mb"] = latest.Size() >> 20
	out["mtime"] = latest.ModTime().Unix()
	out["age_hours"] = int64(time.Since(latest.ModTime()).Hours())
	if _, err := os.Stat(filepath.Join(s.backupDir, latestName+".sha256")); err == nil {
		out["sha256_file"] = true
	} else {
		out["sha256_file"] = false
	}
	return out
}

// handleAdminOverview 是运维面板的入口：仓库规模、墓碑、磁盘、备份、
// 审计条数和最近审计时间一次返回，排查不用登服务器逐个 sqlite3。
func (s *Server) handleAdminOverview(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	names := []string{}
	if ents, err := os.ReadDir(filepath.Join(s.dataDir, "vaults")); err == nil {
		for _, e := range ents {
			if e.IsDir() {
				names = append(names, e.Name())
			}
		}
	}
	vaults := make([]map[string]any, 0, len(names))
	var totalFiles, totalDirs, totalDeleted int
	var totalBytes int64
	for _, n := range names {
		v, err := s.vault(n)
		if err != nil {
			vaults = append(vaults, map[string]any{"name": n, "error": err.Error()})
			continue
		}
		files, dirs, deleted := v.Counts()
		_, bytes := v.Stats()
		totalFiles += files
		totalDirs += dirs
		totalDeleted += deleted
		totalBytes += bytes
		vaults = append(vaults, map[string]any{
			"name": n, "rev": v.Rev(), "files": files, "dirs": dirs,
			"deleted": deleted, "bytes": bytes,
		})
	}
	out := map[string]any{
		"ok": true, "version": serverVersion,
		"uptime_sec": int64(time.Since(s.startAt).Seconds()),
		"vaults":     vaults,
		"totals": map[string]any{
			"files": totalFiles, "dirs": totalDirs, "deleted": totalDeleted, "bytes": totalBytes,
		},
		"gc_last": s.gcLast, "gc_days": s.gcDays, "base_days": s.baseDays,
		"rate_limit": s.rateLimit, "max_file_mb": s.maxFile >> 20, "min_free_mb": s.minFree >> 20,
		"backup": s.backupStatus(),
	}
	if free, total, err := diskFree(s.dataDir); err == nil {
		out["disk_free_mb"] = free >> 20
		out["disk_total_mb"] = total >> 20
	}
	if s.audit != nil {
		if n, last, err := s.audit.Count(0); err == nil {
			out["audit_count"] = n
			out["audit_last"] = last
			out["audit_dropped"] = s.audit.Dropped()
		}
		now := time.Now()
		if n, err := s.audit.CountOp("delete", now.Add(-time.Hour).Unix()); err == nil {
			out["deletes_1h"] = n
		}
		if n, err := s.audit.CountOp("delete", now.Add(-24*time.Hour).Unix()); err == nil {
			out["deletes_24h"] = n
		}
	}
	writeJSON(w, 200, out)
}

func (s *Server) handleAdminAudit(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	if s.audit == nil {
		fail(w, 503, "审计库未启用")
		return
	}
	q := r.URL.Query()
	limit, _ := strconv.Atoi(q.Get("limit"))
	status, _ := strconv.Atoi(q.Get("status"))
	entries, err := s.audit.Query(AuditFilter{
		Vault: q.Get("vault"), Op: q.Get("op"), Device: q.Get("device"),
		Path: q.Get("path"), Since: parseSince(q.Get("since")),
		Until: parseSince(q.Get("until")), Status: status, Limit: limit,
	})
	if err != nil {
		fail(w, 500, err.Error())
		return
	}
	writeJSON(w, 200, map[string]any{"entries": entries, "count": len(entries), "now": time.Now().Unix()})
}

func (s *Server) handleAdminEvents(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	q := r.URL.Query()
	limit, _ := strconv.Atoi(q.Get("limit"))
	vault := q.Get("vault")
	names := []string{}
	if vault != "" {
		names = []string{vault}
	} else if ents, err := os.ReadDir(filepath.Join(s.dataDir, "vaults")); err == nil {
		for _, e := range ents {
			if e.IsDir() {
				names = append(names, e.Name())
			}
		}
	}
	out := map[string]any{}
	for _, n := range names {
		v, err := s.vault(n)
		if err != nil {
			out[n] = map[string]any{"error": err.Error()}
			continue
		}
		events, err := v.Events(limit, q.Get("op"), q.Get("device"))
		if err != nil {
			out[n] = map[string]any{"error": err.Error()}
			continue
		}
		out[n] = map[string]any{"entries": events, "count": len(events)}
	}
	writeJSON(w, 200, map[string]any{"vaults": out, "now": time.Now().Unix()})
}

func (s *Server) handleAdminDeleted(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	q := r.URL.Query()
	vault := q.Get("vault")
	names := []string{}
	if vault != "" {
		names = []string{vault}
	} else if ents, err := os.ReadDir(filepath.Join(s.dataDir, "vaults")); err == nil {
		for _, e := range ents {
			if e.IsDir() {
				names = append(names, e.Name())
			}
		}
	}
	out := map[string]any{}
	for _, n := range names {
		v, err := s.vault(n)
		if err != nil {
			out[n] = map[string]any{"error": err.Error()}
			continue
		}
		heads := v.Deleted()
		entries := make([]map[string]any, 0, len(heads))
		for _, h := range heads {
			entries = append(entries, map[string]any{
				"path": h.Path, "hash": h.Hash, "size": h.Size, "dir": h.Dir,
				"device": h.Device, "updated": h.Updated,
			})
		}
		out[n] = map[string]any{"entries": entries, "count": len(entries)}
	}
	writeJSON(w, 200, map[string]any{"vaults": out, "now": time.Now().Unix()})
}

type adminRestoreReq struct {
	Vault   string `json:"vault"`
	Device  string `json:"device"`
	Confirm string `json:"confirm"`
}

// handleAdminRestoreDeleted 是批量救灾入口：必须显式 confirm=RESTORE。
// 只恢复墓碑，不覆盖仍然存活的 head；每一步都走正常历史版本，不直接改库。
func (s *Server) handleAdminRestoreDeleted(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	if r.Method != http.MethodPost {
		fail(w, 405, "只支持 POST")
		return
	}
	var req adminRestoreReq
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		fail(w, 400, "请求体解析失败")
		return
	}
	if req.Confirm != "RESTORE" {
		fail(w, 400, "需要 confirm=RESTORE 才会执行批量恢复")
		return
	}
	v, err := s.vault(req.Vault)
	if err != nil {
		fail(w, 400, err.Error())
		return
	}
	device := req.Device
	if device == "" {
		device = "ops-restore"
	}
	heads := v.Deleted()
	restored, failed := 0, 0
	errs := []string{}
	for _, h := range heads {
		if h.Dir {
			if _, err := v.RestoreDir(h.Path, device); err != nil {
				failed++
				if len(errs) < 20 {
					errs = append(errs, h.Path+": "+err.Error())
				}
			} else {
				restored++
			}
			continue
		}
		if h.Hash == "" {
			continue
		}
		if _, err := v.Restore(h.Path, device, h.Hash); err != nil {
			failed++
			if len(errs) < 20 {
				errs = append(errs, h.Path+": "+err.Error())
			}
		} else {
			restored++
		}
	}
	writeJSON(w, 200, map[string]any{
		"ok": true, "vault": req.Vault, "restored": restored, "failed": failed,
		"errors": errs, "remaining": len(v.Deleted()),
	})
}
