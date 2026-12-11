package main

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

const serverVersion = "0.11.9"

// 与插件 PATH_STATUS_BATCH 保持一致：一次最多按 2048 条路径核对状态。
const PATH_STATUS_BATCH = 2048

type Server struct {
	dataDir   string
	backupDir string
	token     string
	startAt   time.Time
	mu        sync.Mutex
	vaults    map[string]*Vault
	tokens    []DeviceToken
	audit     *AuditStore
	/** 磁盘剩余低于这个字节数就拒绝写入（0 = 不检查） */
	minFree int64
	/** 单个文件上限（字节，0 = 不限制） */
	maxFile int64
	/** 历史版本保留天数 / base blob 额外保留天数 */
	gcDays   int
	baseDays int
	/** 每 IP 每分钟请求上限（0 = 不限制） */
	rateLimit int
	rateMu    sync.Mutex
	rates     map[string]*rateBucket
	/** 上次 GC 完成时间（unix 秒） */
	gcLast int64
	/** 单设备/单 IP 在窗口内最多删除多少个条目；0 = 不限制 */
	bulkDeleteLimit  int
	bulkDeleteWindow int64
	deleteMu         sync.Mutex
	deleteBurst      map[string]*deleteWindow
	/** 用主令牌连上来的设备（主令牌不区分设备，只能展示不能单独吊销） */
	mainDevMu   sync.Mutex
	mainDevices map[string]*SeenDevice
	/** 显式 -no-auth 调试模式；正常启动时令牌为空会直接拒绝启动 */
	noAuth bool
	/** 是否允许同步 .obsidian/.trash 这类配置目录，默认禁止 */
	allowConfigPaths bool
	/** 分块上传按 upload id 串行化：chunk 与 finish 必须互斥，但不能互相阻塞不同上传 */
	uploadMu    sync.Mutex
	uploadLocks map[string]*sync.Mutex
}

type deleteWindow struct {
	start int64
	count int
}

func NewServer(dataDir, token string) *Server {
	s := &Server{dataDir: dataDir, token: token, startAt: time.Now(), vaults: map[string]*Vault{}, rates: map[string]*rateBucket{}, deleteBurst: map[string]*deleteWindow{}, mainDevices: map[string]*SeenDevice{}, uploadLocks: map[string]*sync.Mutex{}}
	s.loadTokens()
	s.loadMainDevices()
	return s
}

// allowBulkDelete 是服务端的第二道闸：即使客户端版本旧、没有本地保护，
// 同一设备/IP 在窗口内也不能无限删。运维确认时客户端带 X-Bulk-Delete-Confirm 放行。
// 返回 (是否放行, 窗口内已用次数, 上限, 窗口秒数)，供 409 响应体展示
func (s *Server) allowBulkDelete(device, ip, confirm string) (bool, int, int, int64) {
	limit, window := s.bulkDeleteLimit, s.bulkDeleteWindow
	if s.bulkDeleteLimit <= 0 || confirm == "1" {
		return true, 0, limit, window
	}
	key := device + "|" + ip
	now := time.Now().Unix()
	s.deleteMu.Lock()
	defer s.deleteMu.Unlock()
	b := s.deleteBurst[key]
	if b == nil || now-b.start >= s.bulkDeleteWindow {
		b = &deleteWindow{start: now}
		s.deleteBurst[key] = b
	}
	if b.count >= s.bulkDeleteLimit {
		return false, b.count, limit, window
	}
	b.count++
	return true, b.count, limit, window
}

// rateBucket 是一个很小的令牌桶：按分钟配置上限，按秒回填。
type rateBucket struct {
	tokens float64
	last   time.Time
}

func (s *Server) allow(ip string) bool {
	if s.rateLimit <= 0 {
		return true
	}
	now := time.Now()
	s.rateMu.Lock()
	defer s.rateMu.Unlock()
	// 桶是按 IP 常驻的，伪造来源 IP 会把它撑爆。超过阈值就清掉已经回满的桶，
	// 正常客户端几秒内就回满，清掉不影响限流效果。
	if len(s.rates) > 4096 {
		cutoff := now.Add(-2 * time.Minute)
		for k, v := range s.rates {
			if v.last.Before(cutoff) {
				delete(s.rates, k)
			}
		}
	}
	b := s.rates[ip]
	if b == nil {
		b = &rateBucket{tokens: float64(s.rateLimit), last: now}
		s.rates[ip] = b
	}
	// 每秒回填 rate/60，最多存一分钟的量
	b.tokens += now.Sub(b.last).Seconds() * float64(s.rateLimit) / 60
	if b.tokens > float64(s.rateLimit) {
		b.tokens = float64(s.rateLimit)
	}
	b.last = now
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

// clientIP 只在请求来自本机反代（nginx）时才相信转发头，且用最右一段。
// 最左段是客户端自己可以随便写的：用它做限流/审计/删除配额等于没有。
func clientIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	if isLoopback(host) {
		if x := strings.TrimSpace(r.Header.Get("X-Real-IP")); x != "" {
			return x
		}
		if x := r.Header.Get("X-Forwarded-For"); x != "" {
			parts := strings.Split(x, ",")
			return strings.TrimSpace(parts[len(parts)-1])
		}
	}
	return host
}

func isLoopback(host string) bool {
	ip := net.ParseIP(strings.Trim(host, "[]"))
	return ip != nil && ip.IsLoopback()
}

// safePathForWrite 挡住会泄露令牌的配置目录。客户端默认排除它们，
// 但排除项是用户可改的，服务端再挡一道：.obsidian/ 里的 data.json 存着同步令牌，
// 一旦被当普通笔记同步，任何设备令牌都能读到主令牌。
func (s *Server) safePathForWrite(p string) bool {
	if s.allowConfigPaths {
		return true
	}
	low := strings.ToLower(p)
	// 按路径段判断：foo/.obsidian/data.json 这种嵌套配置目录也必须挡住，
	// 否则客户端排除项被改掉后，令牌等敏感文件会被当普通笔记同步
	for _, seg := range strings.Split(low, "/") {
		switch seg {
		case ".obsidian", ".trash", ".git":
			return false
		}
	}
	return true
}

var nameRe = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,64}$`)

func (s *Server) vault(name string) (*Vault, error) {
	if !nameRe.MatchString(name) {
		return nil, errString("vault 名只能是字母数字 . _ -")
	}
	// "." / ".." 能通过正则，但会把数据根目录当成仓库写（state.db、blobs 全落错地方）。
	if strings.Trim(name, ".") == "" {
		return nil, errString("vault 名不能是纯点号")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if v, ok := s.vaults[name]; ok {
		return v, nil
	}
	// 每个仓库常驻一个 SQLite 连接；无上限会让文件名/文件描述符耗尽。
	if len(s.vaults) >= 128 {
		return nil, errString("已加载的仓库过多（上限 128），请检查是否有垃圾仓库")
	}
	v, err := LoadVault(filepath.Join(s.dataDir, "vaults", name))
	if err != nil {
		return nil, err
	}
	s.vaults[name] = v
	return v, nil
}

func (s *Server) vaultNames() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, 0, len(s.vaults))
	for k := range s.vaults {
		out = append(out, k)
	}
	return out
}

// health 把磁盘余量、各仓库规模、GC 时间一起吐出来，排查不用登服务器
func (s *Server) health() map[string]any {
	// 按磁盘上的目录列，未加载的仓库也报出来，而不是只看内存里已经打开的那几个
	names := []string{}
	if ents, err := os.ReadDir(filepath.Join(s.dataDir, "vaults")); err == nil {
		for _, e := range ents {
			if e.IsDir() {
				names = append(names, e.Name())
			}
		}
	}
	vs := make([]map[string]any, 0, len(names))
	s.mu.Lock()
	loaded := make(map[string]*Vault, len(s.vaults))
	for k, v := range s.vaults {
		loaded[k] = v
	}
	s.mu.Unlock()
	for _, n := range names {
		// 只报已经加载的仓库，不再为了探活把磁盘上的每个目录都打开一遍
		// （每个仓库一个 SQLite 连接，垃圾仓库多了会直接把 fd 用光）。
		v, ok := loaded[n]
		if !ok {
			vs = append(vs, map[string]any{"name": n, "loaded": false})
			continue
		}
		files, bytes := v.Stats()
		vs = append(vs, map[string]any{
			"name": n, "loaded": true, "rev": v.Rev(), "files": files, "bytes": bytes,
			"epoch": v.Epoch(), "min_visible_rev": v.MinVisibleRev(),
		})
	}
	out := map[string]any{
		"ok": true, "version": serverVersion,
		"uptime_sec":  int64(time.Since(s.startAt).Seconds()),
		"vaults":      vs,
		"gc_last":     s.gcLast,
		"gc_days":     s.gcDays,
		"base_days":   s.baseDays,
		"max_file_mb": s.maxFile >> 20,
		"min_free_mb": s.minFree >> 20,
		"rate_limit":  s.rateLimit,
	}
	if free, total, err := diskFree(s.dataDir); err == nil {
		out["disk_free_mb"] = free >> 20
		out["disk_total_mb"] = total >> 20
	}
	return out
}

// enoughSpace 在写入前挡一道，磁盘满了回 507 而不是写一半
func (s *Server) enoughSpace() (bool, uint64) {
	if s.minFree <= 0 {
		return true, 0
	}
	free, _, err := diskFree(s.dataDir)
	if err != nil {
		return true, 0
	}
	return free >= uint64(s.minFree), free
}

// runGC 对每个仓库做清理。必须走 s.vault()，跟线上共用同一个 Vault 实例，
// 否则会拿旧快照写 index.json、还会把正在写入的 blob 当垃圾删掉。
func (s *Server) runGC(days int) {
	ents, err := os.ReadDir(filepath.Join(s.dataDir, "vaults"))
	if err != nil {
		return
	}
	for _, e := range ents {
		if !e.IsDir() {
			continue
		}
		v, err := s.vault(e.Name())
		if err != nil {
			log.Printf("gc %s: %v", e.Name(), err)
			continue
		}
		files, freed, err := v.GC(days, s.baseDays)
		if err != nil {
			log.Printf("gc %s: %v", e.Name(), err)
			continue
		}
		log.Printf("gc %s: 删除 %d 个历史 blob，释放 %d 字节", e.Name(), files, freed)
	}
	s.gcLast = time.Now().Unix()
}

type errString string

func (e errString) Error() string { return string(e) }

// 只读接口的 GET/HEAD 白名单；写成 POST 也不会误触发副作用。
var readOnlyEndpoints = map[string]bool{
	"/v1/health": true, "/v1/manifest": true, "/v1/blob": true,
	"/v1/versions": true, "/v1/diff": true, "/v1/deleted": true,
	"/v1/watch": true, "/v1/plugin/latest": true, "/v1/plugin/main.js": true,
	"/v1/plugin/styles.css": true, "/v1/admin/overview": true,
	"/v1/admin/audit": true, "/v1/admin/events": true, "/v1/admin/deleted": true,
}

func methodAllowed(path, method string) bool {
	if !readOnlyEndpoints[path] {
		return true
	}
	return method == http.MethodGet || method == http.MethodHead
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

func fail(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

func (s *Server) serveHTTP(w http.ResponseWriter, r *http.Request) {
	// 运维页面本身不含数据，先放行；页面里的每个 API 仍然要管理令牌。
	if r.URL.Path == "/v1/admin/ui" {
		s.handleAdminUI(w, r)
		return
	}
	tok := r.Header.Get("X-Sync-Token")
	if !s.authOK(tok) {
		fail(w, http.StatusUnauthorized, "token 不对")
		return
	}
	// 设备令牌顺手记一下来源 IP / 设备标识，管理页要用；主令牌直接跳过
	s.noteDeviceSeen(tok, clientIP(r), r.Header.Get("X-Device-Id"), r.Header.Get("X-Device-Name"), r.Header.Get("X-Device-Platform"))
	if r.URL.Path != "/v1/health" && !s.allow(clientIP(r)) {
		w.Header().Set("Retry-After", "1")
		fail(w, http.StatusTooManyRequests, "请求太频繁，稍后重试")
		return
	}
	if !methodAllowed(r.URL.Path, r.Method) {
		w.Header().Set("Allow", "GET, HEAD")
		fail(w, http.StatusMethodNotAllowed, "这个接口只支持 GET")
		return
	}
	switch r.URL.Path {
	case "/v1/tokens":
		s.handleTokens(w, r)
	case "/v1/health":
		writeJSON(w, 200, s.health())
	case "/v1/file":
		s.handleFile(w, r)
	case "/v1/delete":
		s.handleDelete(w, r)
	case "/v1/rename":
		s.handleRename(w, r)
	case "/v1/folder":
		s.handleFolder(w, r)
	case "/v1/deleted":
		s.handleDeleted(w, r)
	case "/v1/manifest":
		s.handleManifest(w, r)
	case "/v1/path-status":
		s.handlePathStatus(w, r)
	case "/v1/blob":
		s.handleBlob(w, r)
	case "/v1/versions":
		s.handleVersions(w, r)
	case "/v1/diff":
		s.handleDiff(w, r)
	case "/v1/restore":
		s.handleRestore(w, r)
	case "/v1/resolve":
		s.handleResolve(w, r)
	case "/v1/watch":
		s.handleWatch(w, r)
	case "/v1/gc":
		s.handleGC(w, r)
	case "/v1/upload/init":
		s.handleUploadInit(w, r)
	case "/v1/upload/chunk":
		s.handleUploadChunk(w, r)
	case "/v1/upload/finish":
		s.handleUploadFinish(w, r)
	case "/v1/upload/abort":
		s.handleUploadAbort(w, r)
	case "/v1/plugin/latest":
		s.handlePluginLatest(w, r)
	case "/v1/plugin/main.js":
		s.handlePluginMain(w, r)
	case "/v1/plugin/styles.css":
		s.handlePluginStyles(w, r)
	case "/v1/admin/overview":
		s.handleAdminOverview(w, r)
	case "/v1/admin/audit":
		s.handleAdminAudit(w, r)
	case "/v1/admin/events":
		s.handleAdminEvents(w, r)
	case "/v1/admin/deleted":
		s.handleAdminDeleted(w, r)
	case "/v1/admin/restore-deleted":
		s.handleAdminRestoreDeleted(w, r)
	default:
		fail(w, http.StatusNotFound, "没有这个接口")
	}
}

type fileReq struct {
	Vault   string `json:"vault"`
	Path    string `json:"path"`
	Device  string `json:"device"`
	Base    string `json:"base"`
	Content string `json:"content_b64"`
	Mtime   int64  `json:"mtime"`
}

func (s *Server) handleFile(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		fail(w, 405, "只支持 POST")
		return
	}
	limit := int64(64 << 20) // base64 后大约是原文件的 4/3
	if s.maxFile > 0 {
		limit = s.maxFile/3*4 + (1 << 20)
	}
	r.Body = http.MaxBytesReader(w, r.Body, limit)
	var req fileReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		fail(w, 400, "请求体解析失败: "+err.Error())
		return
	}
	p, err := normalizePath(req.Path)
	if err != nil {
		fail(w, 400, err.Error())
		return
	}
	content, err := base64.StdEncoding.DecodeString(req.Content)
	if err != nil {
		fail(w, 400, "content_b64 解码失败")
		return
	}
	if s.maxFile > 0 && int64(len(content)) > s.maxFile {
		fail(w, 413, "文件超过上限 "+strconv.FormatInt(s.maxFile>>20, 10)+"MB")
		return
	}
	if !s.safePathForWrite(p) {
		fail(w, 400, "这个目录不允许同步（.obsidian/.trash/.git），如需强制请用 -allow-config-paths 启动")
		return
	}
	v, err := s.vault(req.Vault)
	if err != nil {
		fail(w, 400, err.Error())
		return
	}
	if ok, free := s.enoughSpace(); !ok {
		fail(w, http.StatusInsufficientStorage, "服务器磁盘剩余不足（"+strconv.FormatUint(free>>20, 10)+"MB），已暂停写入")
		return
	}
	res, err := v.PutFile(p, req.Device, req.Base, content, req.Mtime)
	if err != nil {
		if errors.Is(err, ErrTypeConflict) {
			fail(w, http.StatusConflict, "同一路径在服务端是目录，不能当文件写；请先处理冲突")
			return
		}
		log.Printf("put file %s/%s: %v", req.Vault, p, err)
		fail(w, 500, "服务端处理失败，请查看服务器日志")
		return
	}
	out := map[string]any{
		"status": res.Status,
		"path":   res.Path,
		"hash":   res.Hash,
		"rev":    res.Rev,
		"mtime":  res.Mtime,
	}
	if res.ConflictPath != "" {
		out["conflict_path"] = res.ConflictPath
	}
	if res.MovedFrom != "" {
		out["moved_from"] = res.MovedFrom
	}
	if res.OursHash != "" {
		out["ours_hash"] = res.OursHash
	}
	if res.TheirsHash != "" {
		out["theirs_hash"] = res.TheirsHash
	}
	// 只有服务端结果和上传内容不一样时才回传正文，省带宽
	if res.Content != nil && hashBytes(res.Content) != hashBytes(content) {
		out["content_b64"] = base64.StdEncoding.EncodeToString(res.Content)
	}
	writeJSON(w, 200, out)
}

type renameReq struct {
	Vault  string `json:"vault"`
	From   string `json:"from"`
	To     string `json:"to"`
	Device string `json:"device"`
}

func (s *Server) handleRename(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		fail(w, 405, "只支持 POST")
		return
	}
	var req renameReq
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		fail(w, 400, "请求体解析失败")
		return
	}
	from, err := normalizePath(req.From)
	if err != nil {
		fail(w, 400, err.Error())
		return
	}
	to, err := normalizePath(req.To)
	if err != nil {
		fail(w, 400, err.Error())
		return
	}
	if !s.safePathForWrite(from) || !s.safePathForWrite(to) {
		fail(w, 400, "这个目录不允许同步（.obsidian/.trash/.git）")
		return
	}
	v, err := s.vault(req.Vault)
	if err != nil {
		fail(w, 400, err.Error())
		return
	}
	res, err := v.Rename(from, to, req.Device)
	if err != nil {
		log.Printf("rename %s/%s -> %s: %v", req.Vault, from, to, err)
		fail(w, 500, "服务端处理失败，请查看服务器日志")
		return
	}
	writeJSON(w, 200, map[string]any{
		"status": res.Status, "path": res.Path, "hash": res.Hash,
		"rev": res.Rev, "moved_from": res.MovedFrom,
	})
}

type folderReq struct {
	Vault    string `json:"vault"`
	Path     string `json:"path"`
	Device   string `json:"device"`
	Explicit bool   `json:"explicit,omitempty"`
}

func (s *Server) handleFolder(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		fail(w, 405, "只支持 POST")
		return
	}
	var req folderReq
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		fail(w, 400, "请求体解析失败")
		return
	}
	p, err := normalizePath(req.Path)
	if err != nil {
		fail(w, 400, err.Error())
		return
	}
	if !s.safePathForWrite(p) {
		fail(w, 400, "这个目录不允许同步（.obsidian/.trash/.git）")
		return
	}
	v, err := s.vault(req.Vault)
	if err != nil {
		fail(w, 400, err.Error())
		return
	}
	res, err := v.PutDir(p, req.Device, req.Explicit)
	if err != nil {
		if errors.Is(err, ErrTypeConflict) {
			fail(w, http.StatusConflict, "同一路径在服务端是文件，不能当目录写；请先处理冲突")
			return
		}
		log.Printf("mkdir %s/%s: %v", req.Vault, p, err)
		fail(w, 500, "服务端处理失败，请查看服务器日志")
		return
	}
	writeJSON(w, 200, map[string]any{"status": res.Status, "path": res.Path,
		"rev": res.Rev, "mtime": res.Mtime})
}

func (s *Server) handleDeleted(w http.ResponseWriter, r *http.Request) {
	v, err := s.vault(r.URL.Query().Get("vault"))
	if err != nil {
		fail(w, 400, err.Error())
		return
	}
	heads := v.Deleted()
	out := make([]map[string]any, 0, len(heads))
	for _, h := range heads {
		item := map[string]any{
			"path": h.Path, "hash": h.Hash, "size": h.Size, "dir": h.Dir,
			"device": h.Device, "updated": h.Updated,
		}
		if h.Dir {
			item["restore_count"] = v.RestoreDirCount(h.Path)
		}
		out = append(out, item)
	}
	writeJSON(w, 200, map[string]any{"entries": out})
}

type deleteReq struct {
	Vault  string `json:"vault"`
	Path   string `json:"path"`
	Device string `json:"device"`
	Base   string `json:"base"`
}

func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		fail(w, 405, "只支持 POST")
		return
	}
	var req deleteReq
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		fail(w, 400, "请求体解析失败")
		return
	}
	p, err := normalizePath(req.Path)
	if err != nil {
		fail(w, 400, err.Error())
		return
	}
	if !s.safePathForWrite(p) {
		fail(w, 400, "这个目录不允许同步（.obsidian/.trash/.git）")
		return
	}
	v, err := s.vault(req.Vault)
	if err != nil {
		fail(w, 400, err.Error())
		return
	}
	if ok, used, limit, window := s.allowBulkDelete(req.Device, clientIP(r), r.Header.Get("X-Bulk-Delete-Confirm")); !ok {
		// JSON 化 409：新客户端按 code 识别；error 保留原文案，旧客户端的正则仍可用
		writeJSON(w, 409, map[string]any{
			"code":           "batch-delete-protect",
			"error":          "批量删除保护：同一设备在短时间内删除过多条目，已中止；如确认要批量删除，请在插件设置里临时打开「允许批量删除（危险）」后重试",
			"window_seconds": window,
			"limit":          limit,
			"used":           used,
		})
		return
	}
	res, err := v.Delete(p, req.Device, req.Base)
	if err != nil {
		log.Printf("delete %s/%s: %v", req.Vault, p, err)
		fail(w, 500, "服务端处理失败，请查看服务器日志")
		return
	}
	if res.Status == "need-children" {
		// 目录还有存活子项：不再级联删除，交给客户端逐文件删除（每个文件都有自己的 base 保护）。
		writeJSON(w, http.StatusConflict, map[string]any{
			"status": res.Status, "path": res.Path, "rev": res.Rev,
			"children": res.Children, "child_count": res.ChildCount,
			"error": "目录里还有未同步或已被改动的文件，已保留；请先处理这些文件",
		})
		return
	}
	writeJSON(w, 200, map[string]any{
		"status": res.Status, "path": res.Path, "hash": res.Hash, "rev": res.Rev,
	})
}

// 一次查询路径上限。推断删除核对通常几十条，2048 足够且挡住整库当路径丢上来。
const maxPathStatusPaths = 2048

type pathStatusReq struct {
	Vault string   `json:"vault"`
	Paths []string `json:"paths"`
}

// handlePathStatus 按路径批量返回 live / deleted / absent，并附带该前缀下
// 是否还有存活子文件。只读，给客户端替代 GET /v1/manifest?since=0 做局部核对。
func (s *Server) handlePathStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		fail(w, 405, "只支持 POST")
		return
	}
	var req pathStatusReq
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		fail(w, 400, "请求体解析失败")
		return
	}
	if len(req.Paths) > maxPathStatusPaths {
		fail(w, 400, "一次最多查询 "+strconv.Itoa(maxPathStatusPaths)+" 条路径")
		return
	}
	norm := make([]string, 0, len(req.Paths))
	for _, raw := range req.Paths {
		p, err := normalizePath(raw)
		if err != nil {
			fail(w, 400, err.Error())
			return
		}
		norm = append(norm, p)
	}
	v, err := s.vault(req.Vault)
	if err != nil {
		fail(w, 400, err.Error())
		return
	}
	rev, epoch, entries := v.PathStatus(norm)
	writeJSON(w, 200, map[string]any{
		"rev":         rev,
		"vault_epoch": epoch,
		"entries":     entries,
	})
}

func (s *Server) handleManifest(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	v, err := s.vault(q.Get("vault"))
	if err != nil {
		fail(w, 400, err.Error())
		return
	}
	var since int64
	if q.Get("since") != "" {
		n, err := strconv.ParseInt(q.Get("since"), 10, 64)
		if err != nil {
			fail(w, 400, "since 必须是整数")
			return
		}
		since = n
	}
	rev, entries := v.Manifest(since)
	out := map[string]any{
		"rev": rev, "entries": entries,
		"vault_epoch":     v.Epoch(),
		"min_visible_rev": v.MinVisibleRev(),
	}
	// since 低于墓碑可见性下限：增量可能漏掉已被 GC 的删除，要求客户端走只读全量核对。
	// since=0 本来就是全量拉取，不触发该标记。HTTP 仍回 200，旧客户端忽略新字段。
	if since > 0 && since < v.MinVisibleRev() {
		out["full_required"] = true
	}
	writeJSON(w, 200, out)
}

type pathStatusReq struct {
	Vault string   `json:"vault"`
	Paths []string `json:"paths"`
}

// handlePathStatus 按路径返回权威状态，供客户端在推断删除、目录删除、目录恢复前核对。
// 响应形状与插件 sync-logic.ts 的 parsePathStatusResponse 对齐：
// { rev, vault_epoch, entries:[{path,status,dir,...}] }，按请求顺序且条数相同。
func (s *Server) handlePathStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		fail(w, 405, "只支持 POST")
		return
	}
	var req pathStatusReq
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		fail(w, 400, "请求体解析失败")
		return
	}
	if len(req.Paths) == 0 {
		fail(w, 400, "paths 不能为空")
		return
	}
	if len(req.Paths) > PATH_STATUS_BATCH {
		fail(w, 400, "一次最多查询 2048 条路径")
		return
	}
	v, err := s.vault(req.Vault)
	if err != nil {
		fail(w, 400, err.Error())
		return
	}
	paths := make([]string, len(req.Paths))
	for i, raw := range req.Paths {
		p, err := normalizePath(raw)
		if err != nil {
			fail(w, 400, err.Error())
			return
		}
		paths[i] = p
	}
	rev, entries := v.PathStatus(paths)
	writeJSON(w, 200, map[string]any{
		"rev": rev, "vault_epoch": v.Epoch(), "entries": entries,
	})
}

func (s *Server) handleBlob(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	v, err := s.vault(q.Get("vault"))
	if err != nil {
		fail(w, 400, err.Error())
		return
	}
	h := q.Get("hash")
	if !validHash(h) {
		fail(w, 400, "hash 不合法")
		return
	}
	f, err := os.Open(v.BlobPath(h))
	if err != nil {
		fail(w, 404, "没有这个 blob")
		return
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		fail(w, 500, err.Error())
		return
	}
	// 直接按文件流发；ServeContent 自带 Range / If-Modified-Since，内存只占一个缓冲区
	http.ServeContent(w, r, "", st.ModTime(), f)
}

// /v1/versions?vault=&path=  某个文件的版本时间线
func (s *Server) handleVersions(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	v, err := s.vault(q.Get("vault"))
	if err != nil {
		fail(w, 400, err.Error())
		return
	}
	p, err := normalizePath(q.Get("path"))
	if err != nil {
		fail(w, 400, err.Error())
		return
	}
	vers, err := v.History(p)
	if err != nil {
		fail(w, 500, err.Error())
		return
	}
	head := v.Head(p)
	writeJSON(w, 200, map[string]any{
		"path":     p,
		"head":     head,
		"versions": vers,
	})
}

// /v1/diff?vault=&from=<hash>&to=<hash>
func (s *Server) handleDiff(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	v, err := s.vault(q.Get("vault"))
	if err != nil {
		fail(w, 400, err.Error())
		return
	}
	fromHash, toHash := q.Get("from"), q.Get("to")
	if fromHash == "" || toHash == "" {
		fail(w, 400, "from / to 都要给")
		return
	}
	// 先校验格式再拼 blob 路径：否则 ../../ 之类的值会被 BlobPath 用来做 Stat 探测
	if !validHash(fromHash) || !validHash(toHash) {
		fail(w, 400, "hash 不合法")
		return
	}
	// 两个几百 MB 的 blob 一起丢给 git diff 会把 1.5G 的机器打爆，先挡住。
	if st, err := os.Stat(v.BlobPath(toHash)); err == nil && st.Size() > 16<<20 {
		fail(w, 413, "文件超过 16MB，不做文本对比")
		return
	}
	if st, err := os.Stat(v.BlobPath(fromHash)); err == nil && st.Size() > 16<<20 {
		fail(w, 413, "文件超过 16MB，不做文本对比")
		return
	}
	fromB, err := v.Blob(fromHash)
	if err != nil {
		fail(w, 404, "旧版本不存在")
		return
	}
	toB, err := v.Blob(toHash)
	if err != nil {
		fail(w, 404, "新版本不存在")
		return
	}
	d, err := unifiedDiff(fromB, toB)
	if err != nil {
		log.Printf("diff %s/%s: %v", q.Get("vault"), toHash, err)
		fail(w, 500, "生成差异失败，请查看服务器日志")
		return
	}
	writeJSON(w, 200, map[string]any{"diff": d})
}

type restoreReq struct {
	Vault  string `json:"vault"`
	Path   string `json:"path"`
	Device string `json:"device"`
	Hash   string `json:"hash"`
	Dir    bool   `json:"dir"`
}

func (s *Server) handleRestore(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		fail(w, 405, "只支持 POST")
		return
	}
	var req restoreReq
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		fail(w, 400, "请求体解析失败")
		return
	}
	p, err := normalizePath(req.Path)
	if err != nil {
		fail(w, 400, err.Error())
		return
	}
	if !s.safePathForWrite(p) {
		fail(w, 400, "这个目录不允许同步（.obsidian/.trash/.git）")
		return
	}
	v, err := s.vault(req.Vault)
	if err != nil {
		fail(w, 400, err.Error())
		return
	}
	if req.Dir {
		n, err := v.RestoreDir(p, req.Device)
		if err != nil {
			fail(w, 400, err.Error())
			return
		}
		writeJSON(w, 200, map[string]any{"status": "restored", "path": p, "count": n})
		return
	}
	if !validHash(req.Hash) {
		fail(w, 400, "hash 不合法")
		return
	}
	res, err := v.Restore(p, req.Device, req.Hash)
	if err != nil {
		fail(w, 400, err.Error())
		return
	}
	out := map[string]any{"status": res.Status, "path": res.Path, "hash": res.Hash, "rev": res.Rev}
	if res.Content != nil {
		out["content_b64"] = base64.StdEncoding.EncodeToString(res.Content)
	}
	writeJSON(w, 200, out)
}

type resolveReq struct {
	Vault        string `json:"vault"`
	Path         string `json:"path"`
	Device       string `json:"device"`
	Hash         string `json:"hash"`
	ConflictPath string `json:"conflict_path"`
}

func (s *Server) handleResolve(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		fail(w, 405, "只支持 POST")
		return
	}
	var req resolveReq
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		fail(w, 400, "请求体解析失败")
		return
	}
	p, err := normalizePath(req.Path)
	if err != nil {
		fail(w, 400, err.Error())
		return
	}
	if !s.safePathForWrite(p) {
		fail(w, 400, "这个目录不允许同步（.obsidian/.trash/.git）")
		return
	}
	cp := ""
	if strings.TrimSpace(req.ConflictPath) != "" {
		// 冲突副本路径也走一遍规范化和写路径校验，避免任意路径被顺手立墓碑。
		cp, err = normalizePath(req.ConflictPath)
		if err != nil {
			fail(w, 400, "conflict_path 不合法: "+err.Error())
			return
		}
		if !s.safePathForWrite(cp) {
			fail(w, 400, "冲突副本目录不允许同步（.obsidian/.trash/.git）")
			return
		}
	}
	v, err := s.vault(req.Vault)
	if err != nil {
		fail(w, 400, err.Error())
		return
	}
	res, err := v.Resolve(p, req.Device, req.Hash, cp)
	if err != nil {
		fail(w, 400, err.Error())
		return
	}
	writeJSON(w, 200, map[string]any{
		"status": res.Status, "path": res.Path, "hash": res.Hash, "rev": res.Rev, "mtime": res.Mtime,
	})
}

// handleWatch 是长轮询：有变化立即返回，没变化最多挂 timeout 秒。
// 比 WebSocket 简单，手机端和 requestUrl 都能用。
func (s *Server) handleWatch(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	v, err := s.vault(q.Get("vault"))
	if err != nil {
		fail(w, 400, err.Error())
		return
	}
	since, _ := strconv.ParseInt(q.Get("since"), 10, 64)
	timeout, _ := strconv.Atoi(q.Get("timeout"))
	if timeout <= 0 {
		timeout = 25
	}
	if timeout > 30 {
		timeout = 30
	}
	deadline := time.Now().Add(time.Duration(timeout) * time.Second)
	for {
		rev := v.Rev()
		if rev != since {
			writeJSON(w, 200, map[string]any{"rev": rev, "changed": true})
			return
		}
		if time.Now().After(deadline) {
			writeJSON(w, 200, map[string]any{"rev": rev, "changed": false})
			return
		}
		select {
		case <-r.Context().Done():
			return
		case <-time.After(500 * time.Millisecond):
		}
	}
}

type gcReq struct {
	Vault string `json:"vault"`
	Days  int    `json:"days"`
}

func (s *Server) handleGC(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		fail(w, 405, "只支持 POST")
		return
	}
	// 这是不可逆操作：清墓碑、清版本行。只允许主令牌调用，设备令牌不行。
	if !s.requireAdmin(w, r) {
		return
	}
	var req gcReq
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		fail(w, 400, "请求体解析失败")
		return
	}
	minDays := s.gcDays
	if minDays <= 0 {
		minDays = 30
	}
	if req.Days < minDays {
		req.Days = minDays
	}
	v, err := s.vault(req.Vault)
	if err != nil {
		fail(w, 400, err.Error())
		return
	}
	log.Printf("手动 GC：vault=%s days=%d（下限 %d）", req.Vault, req.Days, minDays)
	files, bytesFreed, err := v.GC(req.Days, s.baseDays)
	if err != nil {
		log.Printf("gc %s: %v", req.Vault, err)
		fail(w, 500, "GC 失败，请查看服务器日志")
		return
	}
	writeJSON(w, 200, map[string]any{
		"removed_blobs": files, "freed_bytes": bytesFreed, "days": req.Days,
	})
}
