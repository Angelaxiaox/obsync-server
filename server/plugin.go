package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
)

// 插件热更新的两个接口：客户端只认自己的服务器，不依赖 GitHub。
// 运维方式：把新的 main.js / manifest.json 丢进 <dataDir>/plugin/ 即可，重启都不用。

func (s *Server) handlePluginLatest(w http.ResponseWriter, r *http.Request) {
	dir := filepath.Join(s.dataDir, "plugin")
	data, err := os.ReadFile(filepath.Join(dir, "main.js"))
	if err != nil {
		fail(w, http.StatusNotFound, "服务器上还没有插件包")
		return
	}
	man := map[string]any{}
	if raw, err := os.ReadFile(filepath.Join(dir, "manifest.json")); err == nil {
		_ = json.Unmarshal(raw, &man)
	}
	sum := sha256.Sum256(data)
	styles := false
	if _, err := os.Stat(filepath.Join(dir, "styles.css")); err == nil {
		styles = true
	}
	// 客户端每次检查更新都要拿最新结果，不能被中间层缓存
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, map[string]any{
		"version":    man["version"],
		"size":       len(data),
		"sha256":     hex.EncodeToString(sum[:]),
		"manifest":   man,
		"has_styles": styles,
	})
}

func (s *Server) handlePluginStyles(w http.ResponseWriter, r *http.Request) {
	p := filepath.Join(s.dataDir, "plugin", "styles.css")
	if _, err := os.Stat(p); err != nil {
		fail(w, http.StatusNotFound, "没有样式文件")
		return
	}
	w.Header().Set("Content-Type", "text/css; charset=utf-8")
	http.ServeFile(w, r, p)
}

func (s *Server) handlePluginMain(w http.ResponseWriter, r *http.Request) {
	p := filepath.Join(s.dataDir, "plugin", "main.js")
	if _, err := os.Stat(p); err != nil {
		fail(w, http.StatusNotFound, "服务器上还没有插件包")
		return
	}
	w.Header().Set("Content-Type", "application/javascript; charset=utf-8")
	http.ServeFile(w, r, p)
}
