package main

import (
	"bufio"
	"encoding/json"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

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

// putTombstoneGuard 旧设备带着删除前版本回来时，不能复活。
// 命中则返回 deleted-remotely 结果；未命中返回 ok=false。
func putTombstoneGuard(head *Head, base, inHash string) (PutResult, bool) {
	if head == nil || !head.Deleted || head.Hash == "" {
		return PutResult{}, false
	}
	if base == head.Hash || head.Hash == inHash {
		return PutResult{Status: "deleted-remotely", Path: head.Path, Hash: head.Hash,
			Rev: head.Rev, Mtime: head.Mtime}, true
	}
	return PutResult{}, false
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

func (v *Vault) Deleted() []*Head {
	v.mu.Lock()
	defer v.mu.Unlock()

	out := make([]*Head, 0, 16)
	for _, h := range v.heads {
		// 只列真正的删除：改名墓碑 Mtime==0（Hash 可能保留给墓碑保护），
		// 不列出，也不参与整目录恢复。
		if h.Deleted && h.Mtime != 0 && (h.Dir || h.Hash != "") {
			out = append(out, h)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Updated > out[j].Updated })
	return out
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
