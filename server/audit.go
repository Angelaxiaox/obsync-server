package main

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// AuditEntry 是一次 HTTP 操作的可检索记录。它和 Vault.events 的区别：
// events 记“文件状态变化”，audit 记“谁在什么时候从哪个 IP 发了什么请求、结果如何”。
type AuditEntry struct {
	ID         int64  `json:"id,omitempty"`
	Ts         int64  `json:"ts"`
	RequestID  string `json:"request_id,omitempty"`
	Method     string `json:"method,omitempty"`
	Endpoint   string `json:"endpoint,omitempty"`
	Op         string `json:"op,omitempty"`
	Vault      string `json:"vault,omitempty"`
	Path       string `json:"path,omitempty"`
	Device     string `json:"device,omitempty"`
	IP         string `json:"ip,omitempty"`
	UA         string `json:"ua,omitempty"`
	Status     int    `json:"status"`
	Bytes      int64  `json:"bytes,omitempty"`
	DurationMS int64  `json:"duration_ms,omitempty"`
	Error      string `json:"error,omitempty"`
}

// AuditStore 用独立的小 SQLite 库存审计，不碰各仓库的 state.db，
// 避免审计写入和同步写入互相抢锁。批量异步落库，不阻塞请求。
type AuditStore struct {
	db       *sql.DB
	ch       chan AuditEntry
	done     chan struct{}
	wg       sync.WaitGroup
	days     int
	dropped  int64
	logMu    sync.Mutex
	logFile  *os.File
	logPath  string
	logBytes int64
}

const auditSchema = `
CREATE TABLE IF NOT EXISTS audit (
  id          INTEGER PRIMARY KEY AUTOINCREMENT,
  ts          INTEGER NOT NULL,
  request_id  TEXT,
  method      TEXT,
  endpoint    TEXT,
  op          TEXT,
  vault       TEXT,
  path        TEXT,
  device      TEXT,
  ip          TEXT,
  ua          TEXT,
  status      INTEGER,
  bytes       INTEGER,
  duration_ms INTEGER,
  error       TEXT
);
CREATE INDEX IF NOT EXISTS idx_audit_ts     ON audit(ts);
CREATE INDEX IF NOT EXISTS idx_audit_device ON audit(device, ts);
CREATE INDEX IF NOT EXISTS idx_audit_op     ON audit(op, ts);
CREATE INDEX IF NOT EXISTS idx_audit_vault  ON audit(vault, ts);
`

func OpenAudit(dataDir string, days int) (*AuditStore, error) {
	p := filepath.Join(dataDir, "audit.db")
	dsn := "file:" + filepath.ToSlash(p) +
		"?_pragma=journal_mode(WAL)" +
		"&_pragma=synchronous(NORMAL)" +
		"&_pragma=busy_timeout(5000)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(auditSchema); err != nil {
		db.Close()
		return nil, err
	}
	a := &AuditStore{
		db:      db,
		ch:      make(chan AuditEntry, 8192),
		done:    make(chan struct{}),
		days:    days,
		logPath: filepath.Join(dataDir, "audit.jsonl"),
	}
	if f, err := os.OpenFile(a.logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644); err == nil {
		a.logFile = f
		if st, e := f.Stat(); e == nil {
			a.logBytes = st.Size()
		}
	}
	a.wg.Add(1)
	go a.loop()
	if days > 0 {
		if n, err := a.Prune(days); err == nil && n > 0 {
			log.Printf("audit prune: 启动时删除 %d 条超过 %d 天的记录", n, days)
		}
	}
	return a, nil
}

func (a *AuditStore) Close() {
	if a == nil {
		return
	}
	close(a.done)
	a.wg.Wait()
	a.logMu.Lock()
	if a.logFile != nil {
		_ = a.logFile.Close()
		a.logFile = nil
	}
	a.logMu.Unlock()
	if a.db != nil {
		_ = a.db.Close()
	}
}

func (a *AuditStore) Log(e AuditEntry) {
	if a == nil {
		return
	}
	if e.Ts == 0 {
		e.Ts = time.Now().Unix()
	}
	select {
	case a.ch <- e:
	default:
		atomic.AddInt64(&a.dropped, 1)
	}
}

func (a *AuditStore) Dropped() int64 {
	if a == nil {
		return 0
	}
	return atomic.LoadInt64(&a.dropped)
}

func (a *AuditStore) loop() {
	defer a.wg.Done()
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	batch := make([]AuditEntry, 0, 128)
	flush := func() {
		if len(batch) == 0 {
			return
		}
		a.insert(batch)
		a.writeJSONL(batch)
		batch = batch[:0]
	}
	for {
		select {
		case e, ok := <-a.ch:
			if !ok {
				flush()
				return
			}
			batch = append(batch, e)
			if len(batch) >= 128 {
				flush()
			}
		case <-ticker.C:
			flush()
		case <-a.done:
			// 把 channel 里已经排队的记录也落完再退出
			for {
				select {
				case e := <-a.ch:
					batch = append(batch, e)
				default:
					flush()
					return
				}
			}
		}
	}
}

func (a *AuditStore) insert(batch []AuditEntry) {
	tx, err := a.db.Begin()
	if err != nil {
		log.Printf("audit begin: %v", err)
		return
	}
	stmt, err := tx.Prepare(`INSERT INTO audit
		(ts,request_id,method,endpoint,op,vault,path,device,ip,ua,status,bytes,duration_ms,error)
		VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)`)
	if err != nil {
		_ = tx.Rollback()
		log.Printf("audit prepare: %v", err)
		return
	}
	for _, e := range batch {
		if _, err := stmt.Exec(e.Ts, e.RequestID, e.Method, e.Endpoint, e.Op, e.Vault,
			e.Path, e.Device, e.IP, truncate(e.UA, 300), e.Status, e.Bytes, e.DurationMS, truncate(e.Error, 1000)); err != nil {
			log.Printf("audit insert: %v", err)
		}
	}
	_ = stmt.Close()
	if err := tx.Commit(); err != nil {
		log.Printf("audit commit: %v", err)
	}
}

func (a *AuditStore) writeJSONL(batch []AuditEntry) {
	a.logMu.Lock()
	defer a.logMu.Unlock()
	if a.logFile == nil {
		f, err := os.OpenFile(a.logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			return
		}
		a.logFile = f
	}
	for _, e := range batch {
		b, err := json.Marshal(e)
		if err != nil {
			continue
		}
		n, _ := a.logFile.Write(append(b, '\n'))
		a.logBytes += int64(n)
	}
	// 单文件到 64MB 就按时间归档，保留由外部/磁盘策略处理，至少不会无限长。
	if a.logBytes > 64<<20 {
		_ = a.logFile.Close()
		arch := filepath.Join(filepath.Dir(a.logPath), "audit-"+time.Now().Format("20060102-150405")+".jsonl")
		_ = os.Rename(a.logPath, arch)
		a.logFile = nil
		a.logBytes = 0
	}
}

func (a *AuditStore) Prune(days int) (int64, error) {
	if a == nil || days <= 0 {
		return 0, nil
	}
	cutoff := time.Now().AddDate(0, 0, -days).Unix()
	res, err := a.db.Exec(`DELETE FROM audit WHERE ts < ?`, cutoff)
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	return n, nil
}

type AuditFilter struct {
	Vault  string
	Op     string
	Device string
	Path   string
	Since  int64
	Until  int64
	Status int
	Limit  int
}

func (a *AuditStore) Query(f AuditFilter) ([]AuditEntry, error) {
	if a == nil {
		return nil, nil
	}
	where := []string{"1=1"}
	args := []any{}
	if f.Vault != "" {
		where = append(where, "vault=?")
		args = append(args, f.Vault)
	}
	if f.Op != "" {
		where = append(where, "op=?")
		args = append(args, f.Op)
	}
	if f.Device != "" {
		where = append(where, "device=?")
		args = append(args, f.Device)
	}
	if f.Path != "" {
		where = append(where, "path LIKE ?")
		args = append(args, "%"+f.Path+"%")
	}
	if f.Since > 0 {
		where = append(where, "ts>=?")
		args = append(args, f.Since)
	}
	if f.Until > 0 {
		where = append(where, "ts<=?")
		args = append(args, f.Until)
	}
	if f.Status > 0 {
		where = append(where, "status=?")
		args = append(args, f.Status)
	}
	limit := f.Limit
	if limit <= 0 {
		limit = 200
	}
	if limit > 2000 {
		limit = 2000
	}
	q := `SELECT id,ts,request_id,method,endpoint,op,vault,path,device,ip,ua,status,bytes,duration_ms,error
		FROM audit WHERE ` + strings.Join(where, " AND ") + ` ORDER BY id DESC LIMIT ?`
	args = append(args, limit)
	rows, err := a.db.Query(q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]AuditEntry, 0, limit)
	for rows.Next() {
		var e AuditEntry
		if err := rows.Scan(&e.ID, &e.Ts, &e.RequestID, &e.Method, &e.Endpoint, &e.Op, &e.Vault,
			&e.Path, &e.Device, &e.IP, &e.UA, &e.Status, &e.Bytes, &e.DurationMS, &e.Error); err != nil {
			continue
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func (a *AuditStore) Count(since int64) (int64, int64, error) {
	if a == nil {
		return 0, 0, nil
	}
	var n, last int64
	if err := a.db.QueryRow(`SELECT COUNT(*), COALESCE(MAX(ts),0) FROM audit WHERE ts>=?`, since).Scan(&n, &last); err != nil {
		return 0, 0, err
	}
	return n, last, nil
}

// CountOp 给运维面板做“最近一小时删了多少”的异常检测。
func (a *AuditStore) CountOp(op string, since int64) (int64, error) {
	if a == nil {
		return 0, nil
	}
	var n int64
	err := a.db.QueryRow(`SELECT COUNT(*) FROM audit WHERE op=? AND ts>=?`, op, since).Scan(&n)
	return n, err
}

// ---------- HTTP 审计中间件 ----------

var auditSeq uint64

func newRequestID() string {
	return fmt.Sprintf("%x-%x", time.Now().UnixNano(), atomic.AddUint64(&auditSeq, 1))
}

type auditRecorder struct {
	http.ResponseWriter
	status int
	bytes  int64
	errBuf bytes.Buffer
}

func (w *auditRecorder) WriteHeader(code int) {
	if w.status == 0 {
		w.status = code
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *auditRecorder) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	n, err := w.ResponseWriter.Write(p)
	w.bytes += int64(n)
	if w.status >= 400 && w.errBuf.Len() < 1024 {
		left := 1024 - w.errBuf.Len()
		if len(p) < left {
			left = len(p)
		}
		_, _ = w.errBuf.Write(p[:left])
	}
	return n, err
}

func (w *auditRecorder) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (w *auditRecorder) Unwrap() http.ResponseWriter { return w.ResponseWriter }

var auditPathRe = regexp.MustCompile(`"path"\s*:\s*"((?:\\.|[^"\\])*)"`)
var auditDeviceRe = regexp.MustCompile(`"device"\s*:\s*"((?:\\.|[^"\\])*)"`)
var auditVaultRe = regexp.MustCompile(`"vault"\s*:\s*"((?:\\.|[^"\\])*)"`)

func unquoteJSON(s string) string {
	var out string
	if err := json.Unmarshal([]byte(`"`+s+`"`), &out); err == nil {
		return out
	}
	return s
}

func auditFieldsFromBody(body []byte) (vault, path, device string) {
	if len(body) == 0 {
		return
	}
	if m := auditVaultRe.FindSubmatch(body); len(m) == 2 {
		vault = unquoteJSON(string(m[1]))
	}
	if m := auditPathRe.FindSubmatch(body); len(m) == 2 {
		path = unquoteJSON(string(m[1]))
	}
	if m := auditDeviceRe.FindSubmatch(body); len(m) == 2 {
		device = unquoteJSON(string(m[1]))
	}
	if path == "" {
		// rename 用 from/to，取一个能看懂的方向
		var x struct {
			From string `json:"from"`
			To   string `json:"to"`
		}
		if json.Unmarshal(body, &x) == nil && (x.From != "" || x.To != "") {
			path = x.From + " -> " + x.To
		}
	}
	return
}

func parseAuditBody(r *http.Request, meta *AuditEntry) {
	if r.Body == nil || (r.Method != http.MethodPost && r.Method != http.MethodPut) {
		return
	}
	ep := strings.TrimPrefix(r.URL.Path, "/v1/")
	// 上传正文可能几十 MB：只嗅探开头 16KB 的 JSON 字段，再把完整 body 接回去。
	if ep == "file" || strings.HasPrefix(ep, "upload/") {
		n := int64(16 << 10)
		if r.ContentLength > 0 && r.ContentLength < n {
			n = r.ContentLength
		}
		buf := make([]byte, n)
		got, _ := io.ReadFull(r.Body, buf)
		buf = buf[:got]
		v, p, d := auditFieldsFromBody(buf)
		if meta.Vault == "" {
			meta.Vault = v
		}
		meta.Path = p
		meta.Device = d
		r.Body = io.NopCloser(io.MultiReader(bytes.NewReader(buf), r.Body))
		return
	}
	// 其余写接口的 body 都很小，整份读出来解析后再还原。
	if r.ContentLength > 1<<20 {
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, (1<<20)+1))
	if err != nil || len(body) > 1<<20 {
		r.Body = io.NopCloser(bytes.NewReader(body))
		return
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	v, p, d := auditFieldsFromBody(body)
	if meta.Vault == "" {
		meta.Vault = v
	}
	meta.Path = p
	meta.Device = d
}

func auditOp(endpoint string) string {
	switch endpoint {
	case "/v1/file":
		return "put-file"
	case "/v1/delete":
		return "delete"
	case "/v1/folder":
		return "folder"
	case "/v1/rename":
		return "rename"
	case "/v1/restore":
		return "restore"
	case "/v1/resolve":
		return "resolve"
	case "/v1/upload/init":
		return "upload-init"
	case "/v1/upload/chunk":
		return "upload-chunk"
	case "/v1/upload/finish":
		return "upload-finish"
	case "/v1/upload/abort":
		return "upload-abort"
	case "/v1/gc":
		return "gc"
	case "/v1/tokens":
		return "tokens"
	}
	if strings.HasPrefix(endpoint, "/v1/admin/") {
		return "admin"
	}
	return strings.TrimPrefix(endpoint, "/v1/")
}

func auditWanted(endpoint string, status int) bool {
	if status >= 400 {
		return true
	}
	switch endpoint {
	case "/v1/file", "/v1/delete", "/v1/folder", "/v1/rename", "/v1/restore", "/v1/resolve",
		"/v1/upload/init", "/v1/upload/chunk", "/v1/upload/finish", "/v1/upload/abort",
		"/v1/gc", "/v1/tokens":
		return true
	}
	return strings.HasPrefix(endpoint, "/v1/admin/")
}

// ServeHTTP 包一层审计：业务处理完全不变，结束后异步记一条。
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	rec := &auditRecorder{ResponseWriter: w}
	meta := AuditEntry{
		Ts: start.Unix(), RequestID: newRequestID(),
		Method: r.Method, Endpoint: r.URL.Path, Op: auditOp(r.URL.Path),
		Vault: r.URL.Query().Get("vault"), IP: clientIP(r),
		UA: r.Header.Get("User-Agent"),
	}
	// 只有带有效令牌的请求才值得嗅探 body；否则未认证的人也能逼服务端先读 1MB。
	if s.authOK(r.Header.Get("X-Sync-Token")) {
		parseAuditBody(r, &meta)
	}
	s.serveHTTP(rec, r)
	status := rec.status
	if status == 0 {
		// 处理函数没写任何响应（例如长轮询被客户端断开）
		status = http.StatusOK
	}
	if s.audit != nil && auditWanted(r.URL.Path, status) {
		meta.Status = status
		meta.Bytes = rec.bytes
		meta.DurationMS = time.Since(start).Milliseconds()
		if rec.errBuf.Len() > 0 {
			meta.Error = strings.TrimSpace(rec.errBuf.String())
		}
		s.audit.Log(meta)
	}
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

// parseSince 支持 unix 秒/毫秒，也支持 "2h" / "7d" 这种运维常用写法。
func parseSince(s string) int64 {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0
	}
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		if n > 1_000_000_000_000 {
			return n / 1000
		}
		return n
	}
	if d, err := time.ParseDuration(s); err == nil {
		return time.Now().Add(-d).Unix()
	}
	if strings.HasSuffix(s, "d") {
		if n, err := strconv.Atoi(strings.TrimSuffix(s, "d")); err == nil {
			return time.Now().AddDate(0, 0, -n).Unix()
		}
	}
	return 0
}
