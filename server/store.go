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
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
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

func conflictName(p, device string, ts time.Time) string {
	dir, name := path.Split(p)
	ext := path.Ext(name)
	stem := strings.TrimSuffix(name, ext)
	return path.Join(dir, fmt.Sprintf("%s (conflict %s %s)%s",
		stem, sanitize(device), ts.Format("20060102-150405"), ext))
}

// deadName 判断路径上是否已经有存活 head。冲突副本不能覆盖这些路径。
func (v *Vault) alivePath(p string) bool {
	h := v.heads[p]
	return h != nil && !h.Deleted
}

// uniqueConflictName 在 conflictName 的基础上避开已经存活的同名路径：
// 依次尝试在扩展名前追加 -2、-3…，最多 50 次；仍冲突则退化为带 8 位内容 hash 的名字。
// 二进制冲突和文本冲突两个分支都必须用它，避免同一秒内多次冲突互相覆盖。
func (v *Vault) uniqueConflictName(p, device string, ts time.Time, contentHash string) string {
	base := conflictName(p, device, ts)
	if !v.alivePath(base) {
		return base
	}
	dir, name := path.Split(base)
	ext := path.Ext(name)
	stem := strings.TrimSuffix(name, ext)
	// 从 -2 开始最多尝试 50 个后缀（-2 … -51）
	for i := 2; i <= 51; i++ {
		cp := path.Join(dir, fmt.Sprintf("%s-%d%s", stem, i, ext))
		if !v.alivePath(cp) {
			return cp
		}
	}
	short := contentHash
	if len(short) > 8 {
		short = short[:8]
	}
	return path.Join(dir, stem+"-"+short+ext)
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

// findTombstoneByHash 找最近删除、内容相同的路径，用来识别“重命名/移动”
func (v *Vault) findTombstoneByHash(hash string, within time.Duration) *Head {
	cutoff := time.Now().Add(-within).Unix()
	for _, h := range v.heads {
		// 改名墓碑（Mtime==0）不参与“移动识别”，否则会把新路径误标成旧路径移来的。
		if h.Deleted && h.Mtime != 0 && h.Hash == hash && h.Updated >= cutoff {
			return h
		}
	}
	return nil
}

// PutFile 是核心：服务端裁决客户端上传的改动。
// base 是客户端上次同步时看到的服务端版本哈希；base == 当前 head 说明是干净快进。
func (v *Vault) PutFile(p, device string, base string, content []byte, mtime int64) (PutResult, error) {
	v.mu.Lock()
	defer v.mu.Unlock()

	// 文本统一成 LF/无 BOM 再入库：否则 Windows/iOS 的换行差异会改变哈希，
	// 每次同步都被当成“内容改了”，轻则全库重传，重则生成一堆假冲突副本。
	if !isBinary(content) && utf8.Valid(content) {
		content = normalizeText(content)
	}
	inHash := hashBytes(content)
	head := v.heads[p]
	now := time.Now().Unix()

	// 0. 路径上已经是存活目录：不能拿文件覆盖，显式报类型冲突
	if head != nil && !head.Deleted && head.Dir {
		return PutResult{}, ErrTypeConflict
	}
	// 0.1 已删除目录的墓碑不能被同名文件静默替换成文件，类型切换必须显式处理。
	if head != nil && head.Deleted && head.Dir {
		return PutResult{}, ErrTypeConflict
	}

	// 1. 墓碑保护：旧设备带着删除前的那一版回来，不能复活。
	//    base == 墓碑 hash 说明客户端是基于“被删掉的那版”在改/重传；
	//    内容等于墓碑本体也一样。返回 deleted-remotely，由客户端跟随删除或留本地副本。
	if head != nil && head.Deleted && head.Hash != "" &&
		(base == head.Hash || head.Hash == inHash) {
		return PutResult{Status: "deleted-remotely", Path: p, Hash: head.Hash,
			Rev: head.Rev, Mtime: head.Mtime}, nil
	}

	// 2. 服务端没有这个文件（或删除后由用户显式重建）：直接建立
	if head == nil || head.Deleted {
		if err := v.putBlob(inHash, content); err != nil {
			return PutResult{}, err
		}
		from := ""
		status := "created"
		if head != nil {
			status = "restored"
		} else if ts := v.findTombstoneByHash(inHash, 6*time.Hour); ts != nil {
			// 内容与最近删除的文件一致 —— 当作重命名/移动，历史不断档
			status = "moved"
			from = ts.Path
		}
		v.rev++
		v.setHead(&Head{Path: p, Hash: inHash, Size: int64(len(content)),
			Mtime: mtime, Rev: v.rev, Device: device, Updated: now})
		v.appendVersion(Version{Rev: v.rev, Path: p, Hash: inHash, Size: int64(len(content)),
			Device: device, Op: status, Prev: from, Ts: now})
		v.logEvent(map[string]any{"rev": v.rev, "op": status, "path": p, "hash": inHash,
			"moved_from": from, "device": device, "ts": now})
		return PutResult{Status: status, Path: p, Hash: inHash, Rev: v.rev,
			MovedFrom: from, Mtime: mtime}, v.save()
	}

	// 2. 内容完全一样：什么都不用做
	if head.Hash == inHash {
		return PutResult{Status: "kept", Path: p, Hash: head.Hash, Rev: head.Rev,
			Mtime: head.Mtime}, nil
	}

	// 3. 干净快进
	if base == head.Hash {
		if err := v.putBlob(inHash, content); err != nil {
			return PutResult{}, err
		}
		v.rev++
		v.setHead(&Head{Path: p, Hash: inHash, Size: int64(len(content)),
			Mtime: mtime, Rev: v.rev, Device: device, Updated: now})
		v.appendVersion(Version{Rev: v.rev, Path: p, Hash: inHash, Size: int64(len(content)),
			Device: device, Op: "fast-forward", Prev: head.Hash, Ts: now})
		v.logEvent(map[string]any{"rev": v.rev, "op": "fast-forward", "path": p,
			"from": head.Hash, "to": inHash, "device": device, "ts": now})
		return PutResult{Status: "ok", Path: p, Hash: inHash, Rev: v.rev, Mtime: mtime}, v.save()
	}

	// 4. 并发修改：先确认服务端 head 正文还在。blob 被误删时不能永久 500，
	//    直接把上传内容立成新 head 自愈（历史里仍保留旧的 head hash 作为 Prev）。
	headBlob, err := v.getBlob(head.Hash)
	if err != nil {
		log.Printf("服务端 head 内容缺失，用上传内容自愈 %s（%s）: %v", p, head.Hash, err)
		if err := v.putBlob(inHash, content); err != nil {
			return PutResult{}, err
		}
		v.rev++
		v.setHead(&Head{Path: p, Hash: inHash, Size: int64(len(content)),
			Mtime: mtime, Rev: v.rev, Device: device, Updated: now})
		v.appendVersion(Version{Rev: v.rev, Path: p, Hash: inHash, Size: int64(len(content)),
			Device: device, Op: "recovered", Prev: head.Hash, Ts: now})
		v.logEvent(map[string]any{"rev": v.rev, "op": "head-blob-missing", "path": p,
			"missing": head.Hash, "hash": inHash, "device": device, "ts": now})
		return PutResult{Status: "recovered", Path: p, Hash: inHash, Rev: v.rev,
			Mtime: mtime}, v.save()
	}

	// base 必须是该路径真实出现过的历史版本。查不到就说明客户端的共同祖先
	// 不在服务端历史里（被 GC 掉或本来就不是这条路径的），绝不能拿它做三方合并
	// 把别人的改动静默回退 —— 宁可走冲突副本分支。
	var baseBlob []byte
	if base != "" && base != head.Hash {
		ok, herr := v.hasVersion(p, base)
		if herr != nil {
			log.Printf("检查 base 历史失败 %s: %v（按无共同祖先处理）", p, herr)
		}
		if !ok {
			v.logEvent(map[string]any{"rev": v.rev, "op": "stale-base", "path": p,
				"base": base, "head": head.Hash, "device": device, "ts": now})
			log.Printf("忽略不在历史里的 base %s（%s），改为保留冲突副本", p, base)
		} else if b, err := v.getBlob(base); err == nil {
			baseBlob = b
		}
	}

	if baseBlob == nil || isBinary(headBlob) || isBinary(content) {
		// 没有共同祖先（或二进制）：不猜，保住两边
		cp := v.uniqueConflictName(p, device, time.Now(), inHash)
		if err := v.putBlob(inHash, content); err != nil {
			return PutResult{}, err
		}
		v.rev++
		v.setHead(&Head{Path: cp, Hash: inHash, Size: int64(len(content)),
			Mtime: nowMs(), Rev: v.rev, Device: device, Updated: now})
		v.appendVersion(Version{Rev: v.rev, Path: cp, Hash: inHash, Size: int64(len(content)),
			Device: device, Op: "conflict-copy", Ts: now})
		v.logEvent(map[string]any{"rev": v.rev, "op": "conflict-binary", "path": p,
			"conflict_path": cp, "device": device, "ts": now})
		return PutResult{Status: "conflict", Path: p, Hash: head.Hash, Rev: v.rev,
			Content: headBlob, ConflictPath: cp, Mtime: head.Mtime,
			OursHash: head.Hash, TheirsHash: inHash}, v.save()
	}

	merged, conflicts, err := threeWayMerge(headBlob, baseBlob, content)
	if err != nil {
		return PutResult{}, err
	}

	if conflicts == 0 {
		mHash := hashBytes(merged)
		if err := v.putBlob(mHash, merged); err != nil {
			return PutResult{}, err
		}
		mtime = nowMs()
		v.rev++
		v.setHead(&Head{Path: p, Hash: mHash, Size: int64(len(merged)),
			Mtime: mtime, Rev: v.rev, Device: device, Updated: now})
		v.appendVersion(Version{Rev: v.rev, Path: p, Hash: mHash, Size: int64(len(merged)),
			Device: device, Op: "merged", Prev: head.Hash, Ts: now})
		v.logEvent(map[string]any{"rev": v.rev, "op": "merged", "path": p,
			"from": head.Hash, "to": mHash, "device": device, "ts": now})
		return PutResult{Status: "merged", Path: p, Hash: mHash, Rev: v.rev,
			Content: merged, Mtime: mtime}, v.save()
	}

	// 5. 真冲突：主文件保留远端干净版，上传内容原样留一份副本。
	// 不把带 <<<<<<< 的合并稿写回主文件：主文件必须始终是可读的干净内容，
	// 本地改动只出现在 (conflict ...) 副本里，客户端可以从副本恢复。
	if err := v.putBlob(inHash, content); err != nil {
		return PutResult{}, err
	}
	cp := v.uniqueConflictName(p, device, time.Now(), inHash)
	v.rev++

	v.setHead(&Head{Path: cp, Hash: inHash, Size: int64(len(content)),
		Mtime: nowMs(), Rev: v.rev, Device: device, Updated: now})
	v.appendVersion(Version{Rev: v.rev, Path: cp, Hash: inHash, Size: int64(len(content)),
		Device: device, Op: "conflict-copy", Ts: now})

	v.logEvent(map[string]any{"rev": v.rev, "op": "conflict", "path": p,
		"conflict_path": cp, "segments": conflicts, "device": device, "ts": now})

	return PutResult{Status: "conflict", Path: p, Hash: head.Hash, Rev: v.rev,
		Content: headBlob, ConflictPath: cp, Mtime: head.Mtime,
		OursHash: head.Hash, TheirsHash: inHash}, v.save()
}

// PutFileFromPath 是 PutFile 的流式版本：分块上传完成后正文已经落在磁盘上，
// 干净快进/新建时直接把临时文件复制进 blob 目录，不再整份读进内存。
// 只有真正需要三方合并时才退回 PutFile（读入正文）。
func (v *Vault) PutFileFromPath(p, device, base, src string, size, mtime int64) (PutResult, error) {
	st, err := os.Stat(src)
	if err != nil {
		return PutResult{}, err
	}
	if size > 0 && st.Size() != size {
		return PutResult{}, fmt.Errorf("上传内容大小不一致：声明 %d，实际 %d", size, st.Size())
	}
	// 只读前 8KB 判断二进制，避免为了归一化把几十 MB 的 PDF/图片整份读进内存
	isBin := false
	if f, err := os.Open(src); err == nil {
		head := make([]byte, 8192)
		n, _ := io.ReadFull(f, head)
		f.Close()
		isBin = isBinary(head[:n])
	}
	// 文本和 PutFile 走同一套归一化，避免分块上传绕过换行/BOM 处理
	if !isBin {
		raw, err := os.ReadFile(src)
		if err != nil {
			return PutResult{}, err
		}
		if !utf8.Valid(raw) {
			isBin = true
		} else {
			norm := normalizeText(raw)
			tmp, err := os.CreateTemp("", "obsync-norm-*")
			if err != nil {
				return PutResult{}, err
			}
			tmpName := tmp.Name()
			defer os.Remove(tmpName)
			if _, err := tmp.Write(norm); err != nil {
				tmp.Close()
				return PutResult{}, err
			}
			if err := tmp.Close(); err != nil {
				return PutResult{}, err
			}
			src = tmpName
			size = int64(len(norm))
		}
	}
	if isBin {
		size = st.Size()
	}
	inHash, n, err := hashFile(src)
	if err != nil {
		return PutResult{}, err
	}
	if size > 0 && n != size {
		return PutResult{}, fmt.Errorf("归一化后大小不一致：声明 %d，实际 %d", size, n)
	}

	v.mu.Lock()
	head := v.heads[p]
	now := time.Now().Unix()

	// 与 PutFile 一致：不能拿文件覆盖存活目录
	if head != nil && !head.Deleted && head.Dir {
		v.mu.Unlock()
		return PutResult{}, ErrTypeConflict
	}
	// 已删除目录的墓碑不能被同名文件静默替换成文件，类型切换必须显式处理。
	if head != nil && head.Deleted && head.Dir {
		v.mu.Unlock()
		return PutResult{}, ErrTypeConflict
	}

	// 与 PutFile 一致：墓碑保护，旧设备不能靠重传复活已删除文件。
	// 改名的墓碑 Hash 为空，不能拿空 base 去拦用户新建的同名文件。
	if head != nil && head.Deleted && head.Hash != "" &&
		(base == head.Hash || head.Hash == inHash) {
		res := PutResult{Status: "deleted-remotely", Path: p, Hash: head.Hash,
			Rev: head.Rev, Mtime: head.Mtime}
		v.mu.Unlock()
		return res, nil
	}

	if head == nil || head.Deleted {
		if err := v.putBlobFromFile(inHash, src); err != nil {
			v.mu.Unlock()
			return PutResult{}, err
		}
		from := ""
		status := "created"
		if head != nil {
			status = "restored"
		} else if ts := v.findTombstoneByHash(inHash, 6*time.Hour); ts != nil {
			status = "moved"
			from = ts.Path
		}
		v.rev++
		v.setHead(&Head{Path: p, Hash: inHash, Size: n,
			Mtime: mtime, Rev: v.rev, Device: device, Updated: now})
		v.appendVersion(Version{Rev: v.rev, Path: p, Hash: inHash, Size: n,
			Device: device, Op: status, Prev: from, Ts: now})
		v.logEvent(map[string]any{"rev": v.rev, "op": status, "path": p, "hash": inHash,
			"moved_from": from, "device": device, "ts": now})
		saveErr := v.save()
		v.mu.Unlock()
		return PutResult{Status: status, Path: p, Hash: inHash, Rev: v.rev,
			MovedFrom: from, Mtime: mtime}, saveErr
	}

	if head.Hash == inHash {
		res := PutResult{Status: "kept", Path: p, Hash: head.Hash, Rev: head.Rev, Mtime: head.Mtime}
		v.mu.Unlock()
		return res, nil
	}

	if base == head.Hash {
		if err := v.putBlobFromFile(inHash, src); err != nil {
			v.mu.Unlock()
			return PutResult{}, err
		}
		v.rev++
		v.setHead(&Head{Path: p, Hash: inHash, Size: n,
			Mtime: mtime, Rev: v.rev, Device: device, Updated: now})
		v.appendVersion(Version{Rev: v.rev, Path: p, Hash: inHash, Size: n,
			Device: device, Op: "fast-forward", Prev: head.Hash, Ts: now})
		v.logEvent(map[string]any{"rev": v.rev, "op": "fast-forward", "path": p,
			"from": head.Hash, "to": inHash, "device": device, "ts": now})
		saveErr := v.save()
		v.mu.Unlock()
		return PutResult{Status: "ok", Path: p, Hash: inHash, Rev: v.rev, Mtime: mtime}, saveErr
	}

	// 需要合并：释放锁，让 PutFile 按当前 head 重新裁决（期间别人改了也安全）
	v.mu.Unlock()
	content, err := os.ReadFile(src)
	if err != nil {
		return PutResult{}, err
	}
	return v.PutFile(p, device, base, content, mtime)
}

// Delete 删文件。只有 base 与 head 一致才真删，否则说明别人改过，拒绝删除并返回现状。
// 目录删除不再级联：还有存活子孙时返回 need-children，由客户端先处理。
func (v *Vault) Delete(p, device, base string) (PutResult, error) {
	v.mu.Lock()
	defer v.mu.Unlock()

	head := v.heads[p]
	now := time.Now().Unix()
	if head == nil || head.Deleted {
		return PutResult{Status: "kept", Path: p, Rev: v.rev}, nil
	}
	if base != head.Hash {
		return PutResult{Status: "conflict", Path: p, Hash: head.Hash,
			Rev: head.Rev, Mtime: head.Mtime}, nil
	}

	// 目录还有存活子孙：不改任何状态，把清单交回客户端。
	// 服务端单方面级联会把别人刚写进来的内容一起埋掉，风险太大。
	if head.Dir {
		prefix := p + "/"
		kids := make([]string, 0, 16)
		for path, ch := range v.heads {
			if ch.Deleted || !strings.HasPrefix(path, prefix) {
				continue
			}
			kids = append(kids, path)
		}
		if len(kids) > 0 {
			sort.Strings(kids)
			total := len(kids)
			if len(kids) > 200 {
				kids = kids[:200]
			}
			return PutResult{Status: "need-children", Path: p, Rev: v.rev,
				Children: kids, ChildCount: total}, nil
		}
	}

	v.rev++
	v.setHead(&Head{Path: p, Hash: head.Hash, Size: head.Size, Mtime: nowMs(),
		Rev: v.rev, Deleted: true, Dir: head.Dir, Device: device, Updated: now})
	v.appendVersion(Version{Rev: v.rev, Path: p, Hash: head.Hash, Size: head.Size,
		Device: device, Op: "delete", Prev: head.Hash, Ts: now})
	v.logEvent(map[string]any{"rev": v.rev, "op": "delete", "path": p,
		"device": device, "ts": now})
	return PutResult{Status: "deleted", Path: p, Rev: v.rev}, v.save()
}

// Restore 把某个历史版本重新设为 head。会作为新版本提交，不破坏历史。
func (v *Vault) Restore(p, device, hash string) (PutResult, error) {
	v.mu.Lock()
	defer v.mu.Unlock()

	b, err := v.getBlob(hash)
	if err != nil {
		return PutResult{}, fmt.Errorf("找不到这个版本的内容")
	}
	head := v.heads[p]
	prev := ""
	if head != nil {
		prev = head.Hash
	}
	// 目录不能被文件版本覆盖：否则目录下的子项会变成孤儿
	if head != nil && !head.Deleted && head.Dir {
		return PutResult{}, fmt.Errorf("这个路径现在是目录，不能恢复成文件")
	}
	now := time.Now().Unix()
	mtime := nowMs()
	v.rev++
	v.setHead(&Head{Path: p, Hash: hash, Size: int64(len(b)),
		Mtime: mtime, Rev: v.rev, Device: device, Updated: now})
	v.appendVersion(Version{Rev: v.rev, Path: p, Hash: hash, Size: int64(len(b)),
		Device: device, Op: "restore", Prev: prev, Ts: now})
	v.logEvent(map[string]any{"rev": v.rev, "op": "restore", "path": p,
		"from": prev, "to": hash, "device": device, "ts": now})
	return PutResult{Status: "restored", Path: p, Hash: hash, Rev: v.rev,
		Content: b, Mtime: mtime}, v.save()
}

// RestoreDir 整目录恢复：目录本身和所有被删除的子孙一起复活，作为新版本提交。
func (v *Vault) RestoreDir(p, device string) (int, error) {
	v.mu.Lock()
	defer v.mu.Unlock()

	head := v.heads[p]
	if head == nil || !head.Dir {
		return 0, fmt.Errorf("这个路径不是目录")
	}
	now := time.Now().Unix()
	v.rev++
	v.setHead(&Head{Path: p, Dir: true, Rev: v.rev, Device: device, Updated: now, Mtime: nowMs()})
	v.appendVersion(Version{Rev: v.rev, Path: p, Device: device, Op: "restore-dir", Ts: now})

	prefix := p + "/"
	n := 1
	for path, ch := range v.heads {
		// Mtime==0 是改名墓碑，不是用户删除；整目录恢复时不能把改名前的旧路径复活。
		if !ch.Deleted || ch.Mtime == 0 || !strings.HasPrefix(path, prefix) || (ch.Hash == "" && !ch.Dir) {
			continue
		}
		v.setHead(&Head{
			Path: path, Hash: ch.Hash, Size: ch.Size, Mtime: ch.Mtime,
			Rev: v.rev, Dir: ch.Dir, Device: device, Updated: now,
		})
		v.appendVersion(Version{Rev: v.rev, Path: path, Hash: ch.Hash, Size: ch.Size,
			Device: device, Op: "restore-dir", Ts: now})
		n++
	}
	v.logEvent(map[string]any{"rev": v.rev, "op": "restore-dir", "path": p,
		"children": n - 1, "device": device, "ts": now})
	return n, v.save()
}

// Resolve 把冲突裁决结果落成新 head：客户端选本地版就传本地 hash，选服务端版就传服务端 hash。
// conflictPath 非空时只把服务端清单里真实存在且不是目录的那一条立成墓碑，
// 不做任何路径拼接，避免误伤别的 head。
func (v *Vault) Resolve(p, device, hash, conflictPath string) (PutResult, error) {
	if !validHash(hash) {
		return PutResult{}, fmt.Errorf("hash 不合法")
	}
	v.mu.Lock()
	defer v.mu.Unlock()

	head := v.heads[p]
	// 目录不能用“文件裁决”的方式覆盖
	if head != nil && !head.Deleted && head.Dir {
		return PutResult{}, fmt.Errorf("这个路径是目录，不能作为文件解决冲突")
	}
	// 选中的就是当前 head：主文件不动，但冲突副本仍要清掉。
	// 否则客户端下一轮把副本重新拉回来，用户看到的就是“解决了又出现”。
	if head != nil && !head.Deleted && hash == head.Hash {
		if conflictPath == "" || conflictPath == p {
			return PutResult{Status: "kept", Path: p, Hash: head.Hash, Rev: head.Rev,
				Mtime: head.Mtime}, nil
		}
		cp := v.heads[conflictPath]
		if cp == nil || cp.Deleted || cp.Dir {
			return PutResult{Status: "kept", Path: p, Hash: head.Hash, Rev: head.Rev,
				Mtime: head.Mtime}, nil
		}
		now := time.Now().Unix()
		mtime := nowMs()
		v.rev++
		v.setHead(&Head{Path: conflictPath, Deleted: true, Dir: false,
			Rev: v.rev, Device: device, Updated: now, Mtime: mtime})
		v.appendVersion(Version{Rev: v.rev, Path: conflictPath, Hash: cp.Hash, Size: cp.Size,
			Device: device, Op: "resolve-cleanup", Prev: cp.Hash, Ts: now})
		v.logEvent(map[string]any{"rev": v.rev, "op": "resolve", "path": p, "hash": hash,
			"conflict_path": conflictPath, "device": device, "ts": now})
		return PutResult{Status: "resolved", Path: p, Hash: head.Hash, Rev: v.rev,
			Mtime: head.Mtime}, v.save()
	}

	st, err := os.Stat(v.blobPath(hash))
	if err != nil {
		return PutResult{}, fmt.Errorf("找不到要保留的版本内容")
	}
	prev := ""
	if head != nil {
		prev = head.Hash
	}
	now := time.Now().Unix()
	mtime := nowMs()
	v.rev++
	v.setHead(&Head{Path: p, Hash: hash, Size: st.Size(), Mtime: mtime,
		Rev: v.rev, Device: device, Updated: now})
	v.appendVersion(Version{Rev: v.rev, Path: p, Hash: hash, Size: st.Size(),
		Device: device, Op: "resolve", Prev: prev, Ts: now})

	if conflictPath != "" && conflictPath != p {
		if cp := v.heads[conflictPath]; cp != nil && !cp.Deleted && !cp.Dir {
			v.setHead(&Head{Path: conflictPath, Deleted: true, Dir: false,
				Rev: v.rev, Device: device, Updated: now, Mtime: mtime})
			v.appendVersion(Version{Rev: v.rev, Path: conflictPath, Hash: cp.Hash, Size: cp.Size,
				Device: device, Op: "resolve-cleanup", Prev: cp.Hash, Ts: now})
		}
	}
	v.logEvent(map[string]any{"rev": v.rev, "op": "resolve", "path": p,
		"hash": hash, "conflict_path": conflictPath, "device": device, "ts": now})
	return PutResult{Status: "resolved", Path: p, Hash: hash, Rev: v.rev, Mtime: mtime}, v.save()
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

// PutDir 记录一个空目录。目录没有正文，Hash 为空。
// explicit 表示这是用户明确新建的目录（客户端 folderDirty/create 事件）；
// false 时只允许“普通新建”，不能把服务端刚删除的目录默默推活。
func (v *Vault) PutDir(p, device string, explicit bool) (PutResult, error) {
	v.mu.Lock()
	defer v.mu.Unlock()

	head := v.heads[p]
	// 存活文件不能被目录覆盖；存活目录保持幂等，不碰 Updated/Rev
	if head != nil && !head.Deleted && !head.Dir {
		return PutResult{}, ErrTypeConflict
	}
	if head != nil && !head.Deleted && head.Dir {
		return PutResult{Status: "kept", Path: p, Rev: head.Rev}, nil
	}
	if head != nil && head.Deleted && head.Dir && !explicit {
		// 目录墓碑优先：没有子项的旧空壳不能靠全量扫描恢复。
		// 例外：里面已经有别的设备写入的存活子项，说明不是旧空壳，按新目录恢复。
		if !v.hasLiveChildrenLocked(p) {
			return PutResult{Status: "deleted-remotely", Path: p, Rev: head.Rev,
				Mtime: head.Mtime}, nil
		}
	}
	if head != nil && head.Deleted && !head.Dir && !explicit {
		// 已删除的文件路径上新建同名目录属于类型切换，必须由用户明确建目录触发。
		return PutResult{}, ErrTypeConflict
	}
	now := time.Now().Unix()
	v.rev++
	status := "created"
	if head != nil && head.Deleted {
		status = "restored"
	}
	v.setHead(&Head{Path: p, Dir: true, Rev: v.rev, Device: device, Updated: now})
	v.appendVersion(Version{Rev: v.rev, Path: p, Device: device, Op: "mkdir", Ts: now})
	v.logEvent(map[string]any{"rev": v.rev, "op": "mkdir", "path": p, "device": device, "ts": now})
	return PutResult{Status: status, Path: p, Rev: v.rev}, v.save()
}

// hasLiveChildrenLocked 判断目录前缀下是否还有存活 head（不含路径自身）。调用方必须持锁。
func (v *Vault) hasLiveChildrenLocked(p string) bool {
	prefix := p + "/"
	for path, h := range v.heads {
		if h != nil && !h.Deleted && strings.HasPrefix(path, prefix) {
			return true
		}
	}
	return false
}

// Rename 把一个已存在的文件/目录原地改名。历史记录一起搬到新路径，
// 这样改名后还能接着看旧版本，而不是从零开始。
// 目录改名会连所有子孙路径一起迁移，不再依赖客户端为每个子文件补发 rename。
func (v *Vault) Rename(from, to, device string) (PutResult, error) {
	v.mu.Lock()
	defer v.mu.Unlock()

	from = strings.TrimSuffix(from, "/")
	to = strings.TrimSuffix(to, "/")
	if from == to {
		head := v.heads[from]
		if head == nil {
			return PutResult{Status: "not-found", Path: from, Rev: v.rev}, nil
		}
		return PutResult{Status: "kept", Path: from, Hash: head.Hash, Rev: head.Rev}, nil
	}
	head := v.heads[from]
	if head == nil || head.Deleted {
		return PutResult{Status: "not-found", Path: from, Rev: v.rev}, nil
	}
	if old := v.heads[to]; old != nil && !old.Deleted {
		return PutResult{Status: "conflict", Path: to, Hash: old.Hash, Rev: old.Rev}, nil
	}
	if head.Dir && (to == from || strings.HasPrefix(to, from+"/")) {
		return PutResult{}, fmt.Errorf("不能把目录移进它自己里面")
	}

	now := time.Now().Unix()

	if head.Dir {
		prefix := from + "/"
		type child struct {
			from string
			to   string
			h    Head
		}
		children := make([]child, 0, 16)
		for p, ch := range v.heads {
			if ch.Deleted || !strings.HasPrefix(p, prefix) {
				continue
			}
			np := to + p[len(from):]
			if old := v.heads[np]; old != nil && !old.Deleted {
				return PutResult{Status: "conflict", Path: np, Hash: old.Hash, Rev: old.Rev}, nil
			}
			children = append(children, child{from: p, to: np, h: *ch})
		}

		// 所有子项冲突都确认完再推进 rev：中途返回不能留下 rev 空洞
		v.rev++
		v.setHead(&Head{Path: to, Dir: true, Rev: v.rev, Device: device, Updated: now})
		// 旧路径留墓碑，其它设备才知道要把本地目录/文件删掉
		v.setHead(&Head{Path: from, Deleted: true, Dir: true, Rev: v.rev, Device: device, Updated: now})
		v.appendVersion(Version{Rev: v.rev, Path: to, Device: device, Op: "rename", Prev: from, Ts: now})
		for _, c := range children {
			v.setHead(&Head{
				Path: c.to, Hash: c.h.Hash, Size: c.h.Size, Mtime: c.h.Mtime,
				Rev: v.rev, Dir: c.h.Dir, Device: device, Updated: now,
			})
			// 改名的旧路径不列进“最近删除”：Mtime 留 0，Deleted() 按此过滤。
			// Hash 仍要保留，否则旧设备拿改名前那一版重传时墓碑保护失效。
			v.setHead(&Head{Path: c.from, Deleted: true, Dir: c.h.Dir,
				Hash: c.h.Hash, Size: c.h.Size, Mtime: 0,
				Rev: v.rev, Device: device, Updated: now})
			v.appendVersion(Version{Rev: v.rev, Path: c.to, Hash: c.h.Hash, Size: c.h.Size,
				Device: device, Op: "rename", Prev: c.from, Ts: now})
		}
		v.logEvent(map[string]any{"rev": v.rev, "op": "rename-dir", "path": to,
			"from": from, "children": len(children), "device": device, "ts": now})
		if v.db != nil {
			if err := v.db.renameHistoryPrefix(from, to); err != nil {
				log.Printf("迁移目录历史路径失败 %s -> %s: %v", from, to, err)
			}
		}
		return PutResult{Status: "moved", Path: to, Rev: v.rev, MovedFrom: from}, v.save()
	}

	v.rev++
	v.setHead(&Head{
		Path: to, Hash: head.Hash, Size: head.Size, Mtime: head.Mtime,
		Rev: v.rev, Dir: false, Device: device, Updated: now,
	})
	// 改名的旧路径不列进“最近删除”：Mtime 留 0；Hash 保留，供墓碑保护拦截旧设备重传。
	v.setHead(&Head{Path: from, Deleted: true, Hash: head.Hash, Size: head.Size,
		Mtime: 0, Rev: v.rev, Device: device, Updated: now})
	v.appendVersion(Version{Rev: v.rev, Path: to, Hash: head.Hash, Size: head.Size,
		Device: device, Op: "rename", Prev: from, Ts: now})
	v.logEvent(map[string]any{"rev": v.rev, "op": "rename", "path": to,
		"from": from, "device": device, "ts": now})
	if v.db != nil {
		if err := v.db.renameHistory(from, to); err != nil {
			log.Printf("迁移历史路径失败 %s -> %s: %v", from, to, err)
		}
	}
	return PutResult{Status: "moved", Path: to, Hash: head.Hash, Rev: v.rev, MovedFrom: from}, v.save()
}

// Deleted 返回还在保留期内的已删除条目，供客户端“最近删除”面板恢复。
// conflictCopyRe 只认服务端自己生成的冲突副本名：
// "笔记 (conflict iphone 20261206-221256).md" 或带重名序号的 "-2"。
var conflictCopyRe = regexp.MustCompile(`^(.*) \(conflict [^/]+ [0-9]{8}-[0-9]{6}(?:-[0-9]+)?\)(\.[^.]+)?$`)

// ConflictMainPath 从冲突副本路径还原主文件路径；不是冲突副本返回 false。
func ConflictMainPath(p string) (string, bool) {
	dir := path.Dir(p)
	if dir == "." {
		dir = ""
	}
	m := conflictCopyRe.FindStringSubmatch(path.Base(p))
	if m == nil {
		return "", false
	}
	main := m[1] + m[2]
	if dir != "" {
		main = dir + "/" + main
	}
	return main, true
}

// CleanupExactConflictCopies 找出“内容与主文件完全相同”的冲突副本。
// apply=false 只扫描；apply=true 立墓碑并一次落盘。内容不同、主文件缺失/已删、
// 以及嵌套冲突副本一律保留，交给用户判断。
func (v *Vault) CleanupExactConflictCopies(device string, apply bool) (found, removed, kept int, samples []string, err error) {
	v.mu.Lock()
	defer v.mu.Unlock()

	live := make(map[string]*Head, len(v.heads))
	for p, h := range v.heads {
		if h != nil && !h.Deleted {
			live[p] = h
		}
	}
	now := time.Now().Unix()
	for p, h := range v.heads {
		if h == nil || h.Deleted || h.Dir || h.Hash == "" {
			continue
		}
		mainPath, ok := ConflictMainPath(p)
		if !ok {
			continue
		}
		// 主文件本身也是冲突副本时不级联清理，避免一次删掉一串
		if _, nested := ConflictMainPath(mainPath); nested {
			kept++
			continue
		}
		main := live[mainPath]
		if main == nil || main.Deleted || main.Dir || main.Hash == "" {
			kept++
			continue
		}
		if main.Hash != h.Hash {
			kept++
			continue
		}
		found++
		if len(samples) < 20 {
			samples = append(samples, p)
		}
		if !apply {
			continue
		}
		v.rev++
		v.setHead(&Head{Path: p, Hash: h.Hash, Size: h.Size, Mtime: nowMs(),
			Rev: v.rev, Deleted: true, Device: device, Updated: now})
		v.appendVersion(Version{Rev: v.rev, Path: p, Hash: h.Hash, Size: h.Size,
			Device: device, Op: "cleanup-conflict", Prev: h.Hash, Ts: now})
		v.logEvent(map[string]any{"rev": v.rev, "op": "cleanup-conflict", "path": p,
			"hash": h.Hash, "device": device, "ts": now})
		removed++
	}
	if removed > 0 {
		err = v.save()
	}
	return
}

func (v *Vault) Deleted() []*Head {
	v.mu.Lock()
	defer v.mu.Unlock()

	out := make([]*Head, 0, 16)
	for _, h := range v.heads {
		// 只列真正的删除：改名墓碑的 Hash/Mtime 都是空的，恢复不了也不该出现。
		// 目录删除也列出来，客户端可以整目录恢复。
		if h.Deleted && h.Mtime != 0 && (h.Dir || h.Hash != "") {
			out = append(out, h)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Updated > out[j].Updated })
	return out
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

// PathStatus 是 /v1/path-status 的单条结果。has_live_files / has_live_children
// 与服务端删除保护同口径：只看 path/ 前缀下的子项，不含路径自身。
type PathStatus struct {
	Path            string `json:"path"`
	Status          string `json:"status"`
	Dir             bool   `json:"dir"`
	Hash            string `json:"hash,omitempty"`
	Size            int64  `json:"size,omitempty"`
	Mtime           int64  `json:"mtime,omitempty"`
	Rev             int64  `json:"rev,omitempty"`
	HasLiveFiles    bool   `json:"has_live_files"`
	HasLiveChildren bool   `json:"has_live_children"`
}

// PathStatus 按请求顺序返回每条路径的权威状态（含重复、不存在的路径）。
// 只读：不推进 rev，不加锁以外的副作用。
func (v *Vault) PathStatus(paths []string) (int64, []PathStatus) {
	v.mu.Lock()
	defer v.mu.Unlock()

	want := make(map[string]bool, len(paths))
	for _, p := range paths {
		want[p] = true
	}
	liveFiles := make(map[string]bool)
	liveChildren := make(map[string]bool)
	for hp, h := range v.heads {
		if h == nil || h.Deleted {
			continue
		}
		// 给每个请求的祖先目录累计子项；前缀本身不算自己的子项。
		for i := strings.LastIndex(hp, "/"); i > 0; i = strings.LastIndex(hp[:i], "/") {
			anc := hp[:i]
			if want[anc] {
				liveChildren[anc] = true
				if !h.Dir {
					liveFiles[anc] = true
				}
			}
		}
	}

	out := make([]PathStatus, 0, len(paths))
	for _, p := range paths {
		st := PathStatus{
			Path:            p,
			Status:          "absent",
			HasLiveFiles:    liveFiles[p],
			HasLiveChildren: liveChildren[p],
		}
		if h := v.heads[p]; h != nil {
			st.Dir = h.Dir
			st.Hash = h.Hash
			st.Size = h.Size
			st.Mtime = h.Mtime
			st.Rev = h.Rev
			if h.Deleted {
				st.Status = "deleted"
			} else {
				st.Status = "live"
			}
		}
		out = append(out, st)
	}
	return v.rev, out
}

// RestoreDirCount 预览整目录恢复会带回多少个子项（不含目录本身）。
// 只统计仍保留的删除墓碑；改名墓碑（Mtime==0）不算。
func (v *Vault) RestoreDirCount(p string) int {
	v.mu.Lock()
	defer v.mu.Unlock()
	head := v.heads[p]
	if head == nil || !head.Dir {
		return 0
	}
	prefix := p + "/"
	n := 0
	for path, ch := range v.heads {
		if ch.Deleted && ch.Mtime != 0 && strings.HasPrefix(path, prefix) &&
			(ch.Hash != "" || ch.Dir) {
			n++
		}
	}
	return n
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

// GC 清理两类垃圾：超过保留期的墓碑、没人引用且过期的历史 blob。
// 保留语义：gc-days 只控制墓碑（最近删除）；历史版本行与历史 blob 实际保留
// max(days, baseDays) 天，base-days 是给长时间离线设备留的三方合并基准。
// keep 集必须在 prune 之前算好（下面第 2 步早于第 4 步），否则老 base blob
// 会因为版本行被提前删掉而失去引用，下一轮 GC 就被误删。
func (v *Vault) GC(days, baseDays int) (removedFiles int, removedBytes int64, err error) {
	v.mu.Lock()
	defer v.mu.Unlock()

	if baseDays < days {
		baseDays = days
	}
	baseCutoff := time.Now().AddDate(0, 0, -baseDays).Unix()
	// 墓碑至少保留一年：墓碑一旦删掉，旧设备拿旧稿回来会被当成“新建文件”，
	// 直接把删除复活。墓碑本身只有几百字节，不值得为这点空间冒这个风险。
	tombDays := days
	if tombDays < 365 {
		tombDays = 365
	}
	tombCutoff := time.Now().AddDate(0, 0, -tombDays).Unix()

	// 0. 顺手清掉过期的半截上传
	v.cleanupUploads()

	// 1. 墓碑过期后从索引里移除（至少保留一年，见上面的 tombCutoff）。
	// 移除前先把“被移除墓碑的最大 rev”写进 min_visible_rev：since 低于它的客户端
	// 可能漏掉这些删除，manifest 会据此返回 full_required。先写标记再删头是
	// 保守方向——中途崩溃最多让客户端多做一次全量，不会静默漏删除。
	var maxRemoved int64
	for _, h := range v.heads {
		if h.Deleted && h.Updated < tombCutoff && h.Rev > maxRemoved {
			maxRemoved = h.Rev
		}
	}
	if maxRemoved > v.minVisibleRev {
		v.minVisibleRev = maxRemoved
		if v.db != nil {
			if e := v.db.setMeta("min_visible_rev", itoa(maxRemoved)); e != nil {
				log.Printf("gc 写 min_visible_rev 失败 %s: %v", v.dir, e)
			}
		}
	}
	for p, h := range v.heads {
		if h.Deleted && h.Updated < tombCutoff {
			v.delHead(p)
		}
	}

	// 2. 收集还需要保留的 blob：当前 head + max(days, baseDays) 窗口内的历史
	keep := map[string]bool{}
	for _, h := range v.heads {
		if h.Hash != "" {
			keep[h.Hash] = true
		}
	}
	if v.db != nil {
		if e := v.db.hashesSince(baseCutoff, func(h string) { keep[h] = true }); e != nil {
			log.Printf("gc 读历史失败 %s: %v", v.dir, e)
		}
	} else if f, e := os.Open(filepath.Join(v.dir, "versions.jsonl")); e == nil {
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
		for sc.Scan() {
			var ver Version
			if json.Unmarshal(sc.Bytes(), &ver) != nil {
				continue
			}
			if ver.Ts >= baseCutoff && ver.Hash != "" {
				keep[ver.Hash] = true
			}
		}
		f.Close()
	}

	// 3. 扫 blobs 目录删掉不保留的
	root := filepath.Join(v.dir, "blobs")
	filepath.Walk(root, func(p string, info os.FileInfo, e error) error {
		if e != nil || info == nil || info.IsDir() {
			return nil
		}
		name := info.Name()
		if strings.HasSuffix(name, ".tmp") || len(name) != 64 {
			return nil
		}
		if keep[name] {
			return nil
		}
		// blob 的 mtime 用不上了，按“没有引用”直接删
		if os.Remove(p) == nil {
			removedFiles++
			removedBytes += info.Size()
		}
		return nil
	})

	// 4. 历史行也按 max(days, baseDays) 清：如果只按 days 删，base blob
	// 虽然本轮还在，下一轮就会因为查不到引用被删掉，base-days 等于没生效。
	// events 是排查用的流水，跟历史同窗口清理，避免表无限长。
	if v.db != nil {
		if _, e := v.db.pruneVersionsBefore(baseCutoff); e != nil {
			log.Printf("gc 清理历史行失败 %s: %v", v.dir, e)
		}
		if _, e := v.db.pruneEventsBefore(baseCutoff); e != nil {
			log.Printf("gc 清理事件行失败 %s: %v", v.dir, e)
		}
	}

	return removedFiles, removedBytes, v.save()
}
