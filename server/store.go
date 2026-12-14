package main

import (
	"bufio"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// nowMs 返回毫秒时间戳。Head.Mtime / PutResult.Mtime 一律用毫秒，
// Rev / Updated / Version.Ts 仍是秒，两者不要混。
func nowMs() int64 { return time.Now().UnixMilli() }

// normalizeMtime 把历史遗留的秒级 mtime（小于 1e12）统一折算成毫秒。
// 1e12 毫秒约等于 2001 年，正常毫秒时间戳都在这之后。
func normalizeMtime(ms int64) int64 {
	if ms > 0 && ms < 1_000_000_000_000 {
		return ms * 1000
	}
	return ms
}

// Head 是服务端对某个路径的当前事实（权威版本）
type Head struct {
	Path    string `json:"path"`
	Hash    string `json:"hash"`
	Size    int64  `json:"size"`
	Mtime   int64  `json:"mtime"`
	Rev     int64  `json:"rev"`
	Deleted bool   `json:"deleted,omitempty"`
	// Dir 表示这是一条空目录记录（没有正文，Hash 为空）
	Dir     bool   `json:"dir,omitempty"`
	Device  string `json:"device,omitempty"`
	Updated int64  `json:"updated"`
}

// Version 是某个路径的一个历史版本，写进 versions.jsonl
type Version struct {
	Rev    int64  `json:"rev"`
	Path   string `json:"path"`
	Hash   string `json:"hash"`
	Size   int64  `json:"size"`
	Device string `json:"device"`
	Op     string `json:"op"`
	Prev   string `json:"prev,omitempty"`
	Ts     int64  `json:"ts"`
	// Missing 表示这条历史还在索引里，但对应的 blob 已被 GC 清掉，只能看不能恢复
	Missing bool `json:"missing,omitempty"`
}

type indexFile struct {
	Rev   int64            `json:"rev"`
	Heads map[string]*Head `json:"heads"`
	// Epoch 是库实例标识：重建同名库时变化，客户端用它识别“换库”
	Epoch string `json:"epoch,omitempty"`
	// MinVisibleRev 是被 GC 移除墓碑的最大 rev；since 低于它的增量可能漏删除
	MinVisibleRev int64 `json:"min_visible_rev,omitempty"`
}

type Vault struct {
	mu    sync.Mutex
	dir   string
	rev   int64
	heads map[string]*Head

	// epoch 库实例标识，加载后不变；minVisibleRev 墓碑可见性下限，GC 时单调前进
	epoch         string
	minVisibleRev int64

	// db 是 SQLite 索引；为 nil 时退回老的 index.json 全量写模式
	db *metaDB
	// 本次 save 需要落库的增量，只写变过的行，不再整份重写
	dirty         map[string]*Head
	dels          map[string]bool
	pendingVers   []Version
	pendingEvents []map[string]any
}

func LoadVault(dir string) (*Vault, error) {
	if err := os.MkdirAll(filepath.Join(dir, "blobs"), 0o755); err != nil {
		return nil, err
	}
	v := &Vault{
		dir:   dir,
		heads: map[string]*Head{},
		dirty: map[string]*Head{},
		dels:  map[string]bool{},
	}

	// fail-closed：state.db 已经存在却打不开时必须直接失败，绝不能退回 index.json
	// 拿旧快照继续跑，否则 GC 会按过期引用关系误删 blob。
	dbPath := filepath.Join(dir, "state.db")
	_, statErr := os.Stat(dbPath)
	dbExists := statErr == nil
	if statErr != nil && !os.IsNotExist(statErr) {
		return nil, fmt.Errorf("检查 state.db 失败: %w", statErr)
	}

	if db, err := openMeta(dir); err == nil {
		v.db = db
		empty, e := db.empty()
		if e != nil {
			db.close()
			return nil, e
		}
		if empty {
			indexPath := filepath.Join(dir, "index.json")
			if _, e := os.Stat(indexPath); e == nil {
				n, nv, e := db.importJSON(indexPath, filepath.Join(dir, "versions.jsonl"))
				if e != nil {
					db.close()
					return nil, fmt.Errorf("从 index.json 迁移索引失败: %w", e)
				}
				log.Printf("索引迁移到 SQLite %s: %d 个文件, %d 条历史", dir, n, nv)
			}
		}
		if e := db.loadHeads(v); e != nil {
			db.close()
			return nil, e
		}
		v.epoch = db.getMeta("epoch")
		if n, e := parseInt64(db.getMeta("min_visible_rev")); e == nil {
			v.minVisibleRev = n
		}
		if v.epoch == "" {
			v.epoch = newEpoch(dir)
			if e := db.setMeta("epoch", v.epoch); e != nil {
				db.close()
				return nil, fmt.Errorf("写入 vault epoch 失败: %w", e)
			}
		}
		return v, nil
	} else {
		// 只有原本没有 state.db 时才允许退回 index.json；openMeta 刚创建出来的
		// 半成品文件也算“已存在”，同样不能拿旧快照顶上。
		if dbExists {
			return nil, fmt.Errorf("state.db 存在但打不开，拒绝回退 index.json: %w", err)
		}
		if _, e := os.Stat(dbPath); e == nil {
			return nil, fmt.Errorf("初始化 state.db 失败并留下残缺文件，拒绝回退 index.json: %w", err)
		}
		log.Printf("SQLite 打不开（%v），退回 index.json 模式", err)
	}

	// 只有 state.db 不存在时才走老的 index.json 模式。
	b, err := os.ReadFile(filepath.Join(dir, "index.json"))
	if err != nil {
		if os.IsNotExist(err) {
			v.epoch = newEpoch(dir)
			if e := v.save(); e != nil {
				return nil, fmt.Errorf("写入 vault epoch 失败: %w", e)
			}
			return v, nil
		}
		return nil, fmt.Errorf("读取 index.json 失败: %w", err)
	}
	if strings.TrimSpace(string(b)) == "" {
		return nil, fmt.Errorf("index.json 内容为空，拒绝把旧快照当空库启动")
	}
	var f indexFile
	if err := json.Unmarshal(b, &f); err != nil {
		return nil, fmt.Errorf("index.json 损坏: %w", err)
	}
	v.rev = f.Rev
	v.epoch = f.Epoch
	v.minVisibleRev = f.MinVisibleRev
	if f.Heads != nil {
		v.heads = f.Heads
	}
	for _, h := range v.heads {
		if h != nil {
			h.Mtime = normalizeMtime(h.Mtime)
		}
	}
	if v.epoch == "" {
		v.epoch = newEpoch(dir)
		if e := v.save(); e != nil {
			return nil, fmt.Errorf("写入 vault epoch 失败: %w", e)
		}
	}
	return v, nil
}

// mustHold 调用前已持有 v.mu
func (v *Vault) save() error {
	if v.db == nil {
		f := indexFile{Rev: v.rev, Heads: v.heads, Epoch: v.epoch, MinVisibleRev: v.minVisibleRev}
		b, err := json.Marshal(&f)
		if err != nil {
			return err
		}
		tmp := filepath.Join(v.dir, ".index.tmp")
		out, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
		if err != nil {
			return err
		}
		if _, err := out.Write(b); err != nil {
			out.Close()
			os.Remove(tmp)
			return err
		}
		if err := out.Sync(); err != nil {
			out.Close()
			os.Remove(tmp)
			return fmt.Errorf("刷盘 index.json 失败: %w", err)
		}
		if err := out.Close(); err != nil {
			os.Remove(tmp)
			return err
		}
		if err := os.Rename(tmp, filepath.Join(v.dir, "index.json")); err != nil {
			return err
		}
		syncDir(v.dir)
		return nil
	}

	if len(v.dirty) == 0 && len(v.dels) == 0 && len(v.pendingVers) == 0 && len(v.pendingEvents) == 0 {
		return nil
	}
	ups := make([]*Head, 0, len(v.dirty))
	for _, h := range v.dirty {
		ups = append(ups, h)
	}
	dels := make([]string, 0, len(v.dels))
	for p := range v.dels {
		dels = append(dels, p)
	}
	if err := v.db.commit(v.rev, ups, dels, v.pendingVers, v.pendingEvents); err != nil {
		return err
	}
	v.dirty = map[string]*Head{}
	v.dels = map[string]bool{}
	v.pendingVers = v.pendingVers[:0]
	v.pendingEvents = v.pendingEvents[:0]
	return nil
}

func (v *Vault) setHead(h *Head) {
	v.heads[h.Path] = h
	v.dirty[h.Path] = h
	delete(v.dels, h.Path)
}

// newEpoch 生成库实例标识：目录名 + 随机串。重建同名库时必然变化。
func newEpoch(dir string) string {
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("%s-%d", filepath.Base(dir), time.Now().UnixNano())
	}
	return filepath.Base(dir) + "-" + hex.EncodeToString(b)
}

// Epoch 返回库实例标识，加载后不变
func (v *Vault) Epoch() string {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.epoch
}

// MinVisibleRev 返回墓碑可见性下限：since 低于它的增量拉取可能漏掉已被 GC 的删除
func (v *Vault) MinVisibleRev() int64 {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.minVisibleRev
}

func (v *Vault) delHead(p string) {
	delete(v.heads, p)
	delete(v.dirty, p)
	v.dels[p] = true
}

func (v *Vault) logEvent(m map[string]any) {
	if v.db != nil {
		v.pendingEvents = append(v.pendingEvents, m)
		return
	}
	b, err := json.Marshal(m)
	if err != nil {
		return
	}
	f, err := os.OpenFile(filepath.Join(v.dir, "history.jsonl"),
		os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return
	}
	defer f.Close()
	f.Write(append(b, '\n'))
}

// appendVersion 记录一个历史版本，供版本历史 / 恢复使用
func (v *Vault) appendVersion(ver Version) {
	if v.db != nil {
		v.pendingVers = append(v.pendingVers, ver)
		return
	}
	b, err := json.Marshal(ver)
	if err != nil {
		return
	}
	f, err := os.OpenFile(filepath.Join(v.dir, "versions.jsonl"),
		os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return
	}
	defer f.Close()
	f.Write(append(b, '\n'))
}

func hashBytes(b []byte) string {
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

// validHash 只接受 64 位十六进制，挡住把 ../ 塞进 blob 路径的请求。
func validHash(h string) bool {
	if len(h) != 64 {
		return false
	}
	for _, c := range h {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F') {
			return false
		}
	}
	return true
}

func (v *Vault) blobPath(hash string) string {
	if len(hash) < 3 {
		return filepath.Join(v.dir, "blobs", "_bad", hash)
	}
	return filepath.Join(v.dir, "blobs", hash[:2], hash)
}

// syncDir 尽力把目录项刷到磁盘。部分文件系统（尤其 Windows）不支持目录 fsync，
// 这里只做尽力而为，失败一律忽略，不影响主流程。
func syncDir(dir string) {
	d, err := os.Open(dir)
	if err != nil {
		return
	}
	_ = d.Sync()
	_ = d.Close()
}

func (v *Vault) putBlob(hash string, b []byte) error {
	if !validHash(hash) {
		return fmt.Errorf("hash 不合法")
	}
	p := v.blobPath(hash)
	if _, err := os.Stat(p); err == nil {
		return nil
	}
	dir := filepath.Dir(p)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp := p + ".tmp"
	out, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := out.Write(b); err != nil {
		out.Close()
		os.Remove(tmp)
		return err
	}
	if err := out.Sync(); err != nil {
		out.Close()
		os.Remove(tmp)
		return fmt.Errorf("刷盘 blob 失败: %w", err)
	}
	if err := out.Close(); err != nil {
		os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, p); err != nil {
		return err
	}
	syncDir(dir)
	return nil
}

// putBlobFromFile 与 putBlob 一样，但正文从临时文件流式复制，避免把大文件整份读进内存。
func (v *Vault) putBlobFromFile(hash, src string) error {
	if !validHash(hash) {
		return fmt.Errorf("hash 不合法")
	}
	p := v.blobPath(hash)
	if _, err := os.Stat(p); err == nil {
		return nil
	}
	dir := filepath.Dir(p)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	tmp := p + ".tmp"
	out, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		os.Remove(tmp)
		return err
	}
	if err := out.Sync(); err != nil {
		out.Close()
		os.Remove(tmp)
		return fmt.Errorf("刷盘 blob 失败: %w", err)
	}
	if err := out.Close(); err != nil {
		os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, p); err != nil {
		return err
	}
	syncDir(dir)
	return nil
}

// hashFile 流式计算文件 sha256，顺便返回字节数。
func hashFile(p string) (string, int64, error) {
	f, err := os.Open(p)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
}

func (v *Vault) getBlob(hash string) ([]byte, error) {
	if !validHash(hash) {
		return nil, fmt.Errorf("hash 不合法")
	}
	return os.ReadFile(v.blobPath(hash))
}

// normalizePath 统一成 POSIX 风格、无前导斜杠，并挡掉穿越与控制字符
func normalizePath(p string) (string, error) {
	p = strings.TrimSpace(strings.ReplaceAll(p, "\\", "/"))
	// 前导斜杠全部去掉：只去一个会把 //foo 留成 /foo，生成不一致的 head 路径
	p = strings.TrimLeft(p, "/")
	// 控制字符（尤其 NUL）在 JSON、文件系统、客户端里行为不一致，直接拒绝
	for _, r := range p {
		if r < 0x20 || r == 0x7f {
			return "", fmt.Errorf("路径里不能有控制字符")
		}
	}
	p = path.Clean(p)
	if p == "." || p == "" {
		return "", fmt.Errorf("路径为空")
	}
	if strings.HasPrefix(p, "../") || p == ".." {
		return "", fmt.Errorf("非法路径")
	}
	// 反斜杠已经换成斜杠，这里只兜 Windows 盘符（C:/...）这种绝对路径写法；
	// 普通文件名里的冒号（如 "会议 10:30.md"）在 iOS 上合法，不能一刀切。
	if len(p) >= 3 && p[1] == ':' && p[2] == '/' &&
		((p[0] >= 'a' && p[0] <= 'z') || (p[0] >= 'A' && p[0] <= 'Z')) {
		return "", fmt.Errorf("非法路径")
	}
	return p, nil
}

func sanitize(s string) string {
	if s == "" {
		return "unknown"
	}
	var b strings.Builder
	for _, r := range s {
		switch {
		case r == '/' || r == '\\' || r == ':' || r == '*' || r == '?' ||
			r == '"' || r == '<' || r == '>' || r == '|' || r == ' ':
			b.WriteRune('_')
		case r < 0x20 || r == 0x7f || (r >= 0x80 && r < 0xa0):
			// 控制字符（含换行）会把冲突文件名、事件流和客户端提示搞坏
			b.WriteRune('_')
		default:
			b.WriteRune(r)
		}
	}
	out := b.String()
	// 按字符截断，避免把 UTF-8 多字节字符切一半产生非法文件名
	if rs := []rune(out); len(rs) > 32 {
		out = string(rs[:32])
	}
	return out
}

// ErrTypeConflict 表示同一路径上文件与目录类型冲突。
// api 层用 errors.Is 判断并映射成 409，不能当成 500。
var ErrTypeConflict = errors.New("文件与目录类型冲突")

// PutResult 是上传一个文件后的裁决结果
type PutResult struct {
	Status       string `json:"status"`
	Path         string `json:"path"`
	Hash         string `json:"hash"`
	Rev          int64  `json:"rev"`
	Content      []byte `json:"-"`
	ConflictPath string `json:"conflict_path,omitempty"`
	MovedFrom    string `json:"moved_from,omitempty"`
	Mtime        int64  `json:"mtime"`
	// 冲突时告诉客户端“两边各是什么”，用于并排对比
	OursHash   string `json:"ours_hash,omitempty"`
	TheirsHash string `json:"theirs_hash,omitempty"`
	// 目录删除遇到存活子孙时返回 need-children，客户端要先处理这些路径
	Children   []string `json:"children,omitempty"`
	ChildCount int      `json:"child_count,omitempty"`
}

// History 返回某个路径的全部历史版本（新的在前）。
// 已被 GC 清掉正文的版本会带 Missing，客户端只展示、不允许恢复。
func (v *Vault) History(p string) ([]Version, error) {
	var out []Version
	if v.db != nil {
		vers, err := v.db.history(p)
		if err != nil {
			return nil, err
		}
		out = vers
	} else {
		f, err := os.Open(filepath.Join(v.dir, "versions.jsonl"))
		if err != nil {
			if os.IsNotExist(err) {
				return nil, nil
			}
			return nil, err
		}
		defer f.Close()

		out = make([]Version, 0, 32)
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
		for sc.Scan() {
			line := sc.Bytes()
			if len(line) == 0 {
				continue
			}
			var ver Version
			if json.Unmarshal(line, &ver) != nil {
				continue
			}
			if ver.Path == p {
				out = append(out, ver)
			}
		}
		sort.Slice(out, func(i, j int) bool { return out[i].Rev > out[j].Rev })
	}
	for i := range out {
		if out[i].Hash == "" {
			continue
		}
		if _, err := os.Stat(v.blobPath(out[i].Hash)); err != nil {
			out[i].Missing = true
		}
	}
	return out, nil
}

// hasVersion 判断 (path, hash) 是否真在这条路径的历史里出现过。
// SQLite 模式查 versions 表；老模式扫 versions.jsonl。查询出错由调用方按
// “没有共同祖先”处理，宁可走冲突副本，也不静默回退别人的改动。
func (v *Vault) hasVersion(p, hash string) (bool, error) {
	if v.db != nil {
		return v.db.hasVersion(p, hash)
	}
	f, err := os.Open(filepath.Join(v.dir, "versions.jsonl"))
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, err
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for sc.Scan() {
		if len(sc.Bytes()) == 0 {
			continue
		}
		var ver Version
		if json.Unmarshal(sc.Bytes(), &ver) != nil {
			continue
		}
		if ver.Path == p && ver.Hash == hash {
			return true, nil
		}
	}
	return false, sc.Err()
}

// PathStatusEntry 是 /v1/path-status 对单条路径的判定。
// Status 只能是 live / deleted / absent；HasLiveFiles 表示该路径下（含子目录）
// 是否还有存活的普通文件，供客户端在删目录前核对，不必拉整库清单。
type PathStatusEntry struct {
	Path            string `json:"path"`
	Status          string `json:"status"`
	Dir             bool   `json:"dir,omitempty"`
	Deleted         bool   `json:"deleted,omitempty"`
	Hash            string `json:"hash,omitempty"`
	Size            int64  `json:"size,omitempty"`
	Mtime           int64  `json:"mtime,omitempty"`
	Rev             int64  `json:"rev,omitempty"`
	HasLiveFiles    bool   `json:"has_live_files"`
	LiveFileCount   int    `json:"live_file_count"`
	HasLiveChildren bool   `json:"has_live_children"`
	LiveChildCount  int    `json:"live_child_count"`
}

const (
	pathStatusLive    = "live"
	pathStatusDeleted = "deleted"
	pathStatusAbsent  = "absent"
)

// PathStatus 按已规范化路径查询当前 head，并统计每个路径前缀下的存活子孙。
// 不改数据。paths 须已经过 normalizePath；按请求顺序原样返回（含重复）。
func (v *Vault) PathStatus(paths []string) (rev int64, epoch string, entries []PathStatusEntry) {
	v.mu.Lock()
	defer v.mu.Unlock()

	entries = make([]PathStatusEntry, len(paths))
	for i, p := range paths {
		e := PathStatusEntry{Path: p, Status: pathStatusAbsent}
		if h := v.heads[p]; h != nil {
			if h.Deleted {
				e.Status = pathStatusDeleted
				e.Deleted = true
			} else {
				e.Status = pathStatusLive
			}
			e.Dir = h.Dir
			e.Hash = h.Hash
			e.Size = h.Size
			e.Mtime = h.Mtime
			e.Rev = h.Rev
		}
		prefix := p + "/"
		for hp, h := range v.heads {
			if h.Deleted || !strings.HasPrefix(hp, prefix) {
				continue
			}
			e.LiveChildCount++
			if !h.Dir {
				e.LiveFileCount++
			}
		}
		e.HasLiveFiles = e.LiveFileCount > 0
		e.HasLiveChildren = e.LiveChildCount > 0
		entries[i] = e
	}
	return v.rev, v.epoch, entries
}

// Manifest 返回 rev > since 的所有条目（含删除墓碑）
func (v *Vault) Manifest(since int64) (int64, []*Head) {
	v.mu.Lock()
	defer v.mu.Unlock()

	out := make([]*Head, 0, len(v.heads))
	for _, h := range v.heads {
		if h.Rev > since {
			out = append(out, h)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Rev == out[j].Rev {
			return out[i].Path < out[j].Path
		}
		return out[i].Rev < out[j].Rev
	})
	return v.rev, out
}


func (v *Vault) Head(p string) *Head {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.heads[p]
}

func (v *Vault) Blob(hash string) ([]byte, error) {
	return v.getBlob(hash)
}

// BlobPath 给 http.ServeContent 用：大文件直接按文件流发，不再整份读进内存。
func (v *Vault) BlobPath(hash string) string {
	return v.blobPath(hash)
}

func (v *Vault) Rev() int64 {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.rev
}

// Stats 返回当前仓库的文件数（不含墓碑）和总字节数
func (v *Vault) Stats() (files int, bytes int64) {
	v.mu.Lock()
	defer v.mu.Unlock()
	for _, h := range v.heads {
		if h.Deleted || h.Dir {
			continue
		}
		files++
		bytes += h.Size
	}
	return
}

// Counts 给运维面板用：文件、目录、墓碑分开数，避免把 657 个删除误看成 1848 个文件。
func (v *Vault) Counts() (files, dirs, deleted int) {
	v.mu.Lock()
	defer v.mu.Unlock()
	for _, h := range v.heads {
		if h.Deleted {
			deleted++
			continue
		}
		if h.Dir {
			dirs++
		} else {
			files++
		}
	}
	return
}

// Events 返回变更事件流，供 /v1/admin/events 排查“哪台设备在什么时候删了什么”。
func (v *Vault) Events(limit int, op, device string) ([]map[string]any, error) {
	if v.db == nil {
		return nil, nil
	}
	if limit <= 0 {
		limit = 200
	}
	if limit > 2000 {
		limit = 2000
	}
	where := []string{"1=1"}
	args := []any{}
	if op != "" {
		where = append(where, "op=?")
		args = append(args, op)
	}
	if device != "" {
		where = append(where, "device=?")
		args = append(args, device)
	}
	args = append(args, limit)
	rows, err := v.db.db.Query(`SELECT rev,ts,op,path,device,detail FROM events WHERE `+
		strings.Join(where, " AND ")+` ORDER BY id DESC LIMIT ?`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]map[string]any, 0, limit)
	for rows.Next() {
		var rev, ts int64
		var evOp, evPath, evDevice, detail string
		if err := rows.Scan(&rev, &ts, &evOp, &evPath, &evDevice, &detail); err != nil {
			continue
		}
		out = append(out, map[string]any{
			"rev": rev, "ts": ts, "op": evOp, "path": evPath, "device": evDevice, "detail": detail,
		})
	}
	return out, rows.Err()
}
