package main

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"
)

// uploadMeta 描述一次分块上传，落盘在 .uploads/<id>/meta.json
type uploadMeta struct {
	ID      string `json:"id"`
	Path    string `json:"path"`
	Device  string `json:"device"`
	Base    string `json:"base"`
	Size    int64  `json:"size"`
	Mtime   int64  `json:"mtime"`
	SHA256  string `json:"sha256,omitempty"`
	Created int64  `json:"created"`
}

const uploadTTL = 24 * time.Hour

func (v *Vault) uploadsDir() string { return filepath.Join(v.dir, ".uploads") }

func randID() string {
	b := make([]byte, 12)
	if _, err := rand.Read(b); err != nil {
		// crypto/rand 失败说明系统熵源出了问题，宁可报错也不要生成可预测的 ID
		panic("crypto/rand 不可用: " + err.Error())
	}
	return hex.EncodeToString(b)
}

func validID(id string) bool {
	if len(id) != 24 {
		return false
	}
	for _, c := range id {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

// uploadLock 返回某次上传专属的互斥锁。chunk 和 finish 都拿同一把：
// 最后一个分片还没落盘时 finish 不能去校验半截文件；不同上传之间互不阻塞。
func (s *Server) uploadLock(id string) *sync.Mutex {
	s.uploadMu.Lock()
	defer s.uploadMu.Unlock()
	mu := s.uploadLocks[id]
	if mu == nil {
		mu = &sync.Mutex{}
		s.uploadLocks[id] = mu
	}
	return mu
}

// releaseUploadLock 在会话结束后释放锁对象；只释放本会话，别的上传不受影响。
func (s *Server) releaseUploadLock(id string) {
	s.uploadMu.Lock()
	delete(s.uploadLocks, id)
	s.uploadMu.Unlock()
}

func fileSizeOf(p string) int64 {
	st, err := os.Stat(p)
	if err != nil {
		return 0
	}
	return st.Size()
}

// findResumable 找同一路径、同一设备、同 base、同 mtime、同样大小、同 sha256 且未过期的半截上传。
// 只比大小不够：同长度编辑（12-01 -> 12-02）会把新旧内容拼在一起；sha256 是最后一道保险。
func (v *Vault) findResumable(p, device, base, sha string, size, mtime int64) *uploadMeta {
	ents, err := os.ReadDir(v.uploadsDir())
	if err != nil {
		return nil
	}
	cutoff := time.Now().Add(-uploadTTL).Unix()
	for _, e := range ents {
		if !e.IsDir() {
			continue
		}
		b, err := os.ReadFile(filepath.Join(v.uploadsDir(), e.Name(), "meta.json"))
		if err != nil {
			continue
		}
		var m uploadMeta
		if json.Unmarshal(b, &m) != nil {
			continue
		}
		if m.Path == p && m.Device == device && m.Base == base && m.Size == size &&
			m.Mtime == mtime && m.SHA256 == sha && m.Created >= cutoff {
			return &m
		}
	}
	return nil
}

func (v *Vault) saveUploadMeta(m *uploadMeta) error {
	dir := filepath.Join(v.uploadsDir(), m.ID)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return err
	}
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "meta.json"), b, 0o640); err != nil {
		return err
	}
	f, err := os.OpenFile(filepath.Join(dir, "data.bin"), os.O_CREATE|os.O_WRONLY, 0o640)
	if err != nil {
		return err
	}
	return f.Close()
}

type uploadInitReq struct {
	Vault  string `json:"vault"`
	Path   string `json:"path"`
	Device string `json:"device"`
	Base   string `json:"base"`
	Size   int64  `json:"size"`
	Mtime  int64  `json:"mtime"`
	SHA256 string `json:"sha256"`
}

func (s *Server) handleUploadInit(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		fail(w, 405, "只支持 POST")
		return
	}
	var req uploadInitReq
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
	if req.Size <= 0 || (s.maxFile > 0 && req.Size > s.maxFile) {
		fail(w, 400, "size 不合法（上限 "+strconv.FormatInt(s.maxFile>>20, 10)+"MB）")
		return
	}
	if req.SHA256 != "" && !validHash(req.SHA256) {
		fail(w, 400, "sha256 必须是 64 位十六进制")
		return
	}
	v, err := s.vault(req.Vault)
	if err != nil {
		fail(w, 400, err.Error())
		return
	}
	// 预留空间检查：分块数据会真实落到 .uploads，别等 finish 才发现盘满。
	if ok, free := s.enoughSpace(); !ok {
		fail(w, http.StatusInsufficientStorage, "服务器磁盘剩余不足（"+strconv.FormatUint(free>>20, 10)+"MB），已暂停上传")
		return
	}

	if m := v.findResumable(p, req.Device, req.Base, req.SHA256, req.Size, req.Mtime); m != nil {
		if _, err := os.Stat(filepath.Join(v.uploadsDir(), m.ID, "result.json")); err == nil {
			writeJSON(w, 200, map[string]any{
				"upload_id": m.ID, "offset": m.Size, "resumed": true, "size": m.Size, "done": true,
			})
			return
		}
		off := fileSizeOf(filepath.Join(v.uploadsDir(), m.ID, "data.bin"))
		writeJSON(w, 200, map[string]any{
			"upload_id": m.ID, "offset": off, "resumed": true, "size": m.Size,
		})
		return
	}

	m := &uploadMeta{
		ID: randID(), Path: p, Device: req.Device, Base: req.Base,
		Size: req.Size, Mtime: req.Mtime, SHA256: req.SHA256, Created: time.Now().Unix(),
	}
	if err := v.saveUploadMeta(m); err != nil {
		log.Printf("创建上传会话失败 %s/%s: %v", req.Vault, p, err)
		fail(w, 500, "创建上传会话失败，请查看服务器日志")
		return
	}
	writeJSON(w, 200, map[string]any{
		"upload_id": m.ID, "offset": 0, "resumed": false, "size": m.Size,
	})
}

// handleUploadChunk 追加一块。offset 必须等于服务端当前已收到的字节数，否则回 409 带上正确偏移。
// 追加写用一把全局锁串行化：同一会话并发 chunk 会导致 offset 竞争和数据错位。
func (s *Server) handleUploadChunk(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		fail(w, 405, "只支持 POST")
		return
	}
	q := r.URL.Query()
	id := q.Get("id")
	if !validID(id) {
		fail(w, 400, "upload id 不合法")
		return
	}
	v, err := s.vault(q.Get("vault"))
	if err != nil {
		fail(w, 400, err.Error())
		return
	}
	dir := filepath.Join(v.uploadsDir(), id)
	b, err := os.ReadFile(filepath.Join(dir, "meta.json"))
	if err != nil {
		fail(w, 404, "上传会话不存在或已过期")
		return
	}
	var m uploadMeta
	if json.Unmarshal(b, &m) != nil {
		fail(w, 500, "上传会话损坏")
		return
	}
	if ok, free := s.enoughSpace(); !ok {
		fail(w, http.StatusInsufficientStorage, "服务器磁盘剩余不足（"+strconv.FormatUint(free>>20, 10)+"MB），已暂停上传")
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, 32<<20)
	// 只锁这一次上传：offset 校验和追加写必须原子，但慢客户端不能卡住别人的上传
	mu := s.uploadLock(id)
	mu.Lock()
	defer mu.Unlock()
	dataPath := filepath.Join(dir, "data.bin")
	cur := fileSizeOf(dataPath)
	off, err := strconv.ParseInt(q.Get("offset"), 10, 64)
	if err != nil || off != cur {
		writeJSON(w, 409, map[string]any{"error": "offset 不匹配", "offset": cur})
		return
	}
	f, err := os.OpenFile(dataPath, os.O_WRONLY|os.O_APPEND, 0o640)
	if err != nil {
		log.Printf("打开上传会话文件失败 %s: %v", dataPath, err)
		fail(w, 500, "写入失败，请查看服务器日志")
		return
	}
	n, cpErr := io.Copy(f, r.Body)
	closeErr := f.Close()
	if cpErr != nil {
		fail(w, 500, "写入失败: "+cpErr.Error())
		return
	}
	if closeErr != nil {
		fail(w, 500, "写入失败: "+closeErr.Error())
		return
	}

	total := cur + n
	if total > m.Size {
		// 写超了，截回正确长度
		os.Truncate(dataPath, m.Size)
		writeJSON(w, 400, map[string]any{"error": "内容超出声明大小", "offset": m.Size})
		return
	}
	writeJSON(w, 200, map[string]any{"offset": total, "size": m.Size, "done": total == m.Size})
}

type uploadFinishReq struct {
	Vault string `json:"vault"`
	ID    string `json:"id"`
}

func (s *Server) handleUploadFinish(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		fail(w, 405, "只支持 POST")
		return
	}
	var req uploadFinishReq
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		fail(w, 400, "请求体解析失败")
		return
	}
	if !validID(req.ID) {
		fail(w, 400, "upload id 不合法")
		return
	}
	v, err := s.vault(req.Vault)
	if err != nil {
		fail(w, 400, err.Error())
		return
	}
	dir := filepath.Join(v.uploadsDir(), req.ID)
	// 与 chunk 共用同一把锁：最后一个分片还在追加时，finish 不能按半截内容校验
	mu := s.uploadLock(req.ID)
	mu.Lock()
	defer func() {
		mu.Unlock()
		s.releaseUploadLock(req.ID)
	}()
	// 幂等：上一次 finish 已经成功但响应丢了，直接把当时的结果再回一遍
	if raw, err := os.ReadFile(filepath.Join(dir, "result.json")); err == nil {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(200)
		w.Write(raw)
		return
	}
	b, err := os.ReadFile(filepath.Join(dir, "meta.json"))
	if err != nil {
		fail(w, 404, "上传会话不存在")
		return
	}
	var m uploadMeta
	if json.Unmarshal(b, &m) != nil {
		fail(w, 500, "上传会话损坏")
		return
	}

	dataPath := filepath.Join(dir, "data.bin")
	got := fileSizeOf(dataPath)
	if got != m.Size {
		writeJSON(w, 400, map[string]any{
			"error": "还没传完", "offset": got, "size": m.Size,
		})
		return
	}

	// 客户端声明了整份 sha256 就强制校验：分块拼接错了宁可重传，也不能把错内容设成 head。
	if m.SHA256 != "" {
		sum, n, err := hashFile(dataPath)
		if err != nil {
			fail(w, 500, "读取上传内容失败")
			return
		}
		if n != m.Size || sum != m.SHA256 {
			os.Truncate(dataPath, 0)
			writeJSON(w, 400, map[string]any{
				"error": "内容 sha256 校验失败，已重置这次上传，请重新上传",
			})
			return
		}
	}

	if ok, free := s.enoughSpace(); !ok {
		fail(w, http.StatusInsufficientStorage, "服务器磁盘剩余不足（"+strconv.FormatUint(free>>20, 10)+"MB），已暂停写入")
		return
	}

	// 流式路径：先算哈希，能快进就直接把 data.bin 复制进 blob 目录；
	// 只有需要三方合并的少数情况才把正文读进内存。
	res, err := v.PutFileFromPath(m.Path, m.Device, m.Base, dataPath, m.Size, m.Mtime)
	if err != nil {
		if errors.Is(err, ErrTypeConflict) {
			fail(w, http.StatusConflict, "同一路径在服务端是目录，不能当文件写；请先处理冲突")
			return
		}
		log.Printf("finish upload %s/%s: %v", req.Vault, m.Path, err)
		fail(w, 500, "服务端处理失败，请查看服务器日志")
		return
	}

	out := map[string]any{
		"status": res.Status, "path": res.Path, "hash": res.Hash,
		"rev": res.Rev, "mtime": res.Mtime,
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
	if res.Content != nil {
		out["content_b64"] = base64.StdEncoding.EncodeToString(res.Content)
	}
	// 先落结果再删正文：客户端重试同一条 finish 时不会再走一遍合并，也不会 404
	raw, _ := json.Marshal(out)
	_ = os.WriteFile(filepath.Join(dir, "result.json"), raw, 0o640)
	_ = os.Remove(dataPath)
	writeJSON(w, 200, out)
}

func (s *Server) handleUploadAbort(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		fail(w, 405, "只支持 POST")
		return
	}
	q := r.URL.Query()
	id := q.Get("id")
	if !validID(id) {
		fail(w, 400, "upload id 不合法")
		return
	}
	v, err := s.vault(q.Get("vault"))
	if err != nil {
		fail(w, 400, err.Error())
		return
	}
	mu := s.uploadLock(id)
	mu.Lock()
	defer func() {
		mu.Unlock()
		s.releaseUploadLock(id)
	}()
	os.RemoveAll(filepath.Join(v.uploadsDir(), id))
	writeJSON(w, 200, map[string]any{"ok": true})
}

// cleanupUploadsDir 删掉某个 .uploads 目录下过期的会话；没有 meta.json 的孤儿目录也一并清掉。
func cleanupUploadsDir(dir string) int {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return 0
	}
	cutoff := time.Now().Add(-uploadTTL).Unix()
	n := 0
	for _, e := range ents {
		if !e.IsDir() {
			continue
		}
		full := filepath.Join(dir, e.Name())
		b, err := os.ReadFile(filepath.Join(full, "meta.json"))
		if err != nil {
			// 没有 meta 的目录可能是崩溃留下的；超过 TTL 就清
			if info, ierr := e.Info(); ierr == nil && info.ModTime().Unix() < cutoff {
				os.RemoveAll(full)
				n++
			}
			continue
		}
		var m uploadMeta
		if json.Unmarshal(b, &m) != nil {
			continue
		}
		if m.Created < cutoff {
			os.RemoveAll(full)
			n++
		}
	}
	return n
}

// cleanupUploads 由 GC 调用（已持有 vault 锁）。
func (v *Vault) cleanupUploads() {
	cleanupUploadsDir(v.uploadsDir())
}

// cleanupUploadsAll 与 gc-days 无关地清理所有仓库的过期上传会话：即使不跑历史 GC，
// .uploads 也不能无限涨。
func (s *Server) cleanupUploadsAll() int {
	root := filepath.Join(s.dataDir, "vaults")
	ents, err := os.ReadDir(root)
	if err != nil {
		return 0
	}
	n := 0
	for _, e := range ents {
		if !e.IsDir() {
			continue
		}
		n += cleanupUploadsDir(filepath.Join(root, e.Name(), ".uploads"))
	}
	return n
}
