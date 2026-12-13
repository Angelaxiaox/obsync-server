package main

import (
	"fmt"
	"os"
	"path"
	"regexp"
	"strings"
	"time"
)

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
