package main

import (
	"fmt"
	"io"
	"log"
	"os"
	"strings"
	"time"
	"unicode/utf8"
)

// putTypeConflict 文件写入路径上已是目录（存活或墓碑）时，类型冲突。
// PutFile / PutFileFromPath 共用，避免两处判断漂移。
func putTypeConflict(head *Head) error {
	if head == nil {
		return nil
	}
	if head.Dir {
		return ErrTypeConflict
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

	// 0. 目录类型冲突（存活或墓碑）
	if err := putTypeConflict(head); err != nil {
		return PutResult{}, err
	}

	// 1. 墓碑保护：旧设备带着删除前的那一版回来，不能复活。
	if res, ok := putTombstoneGuard(head, base, inHash); ok {
		res.Path = p
		return res, nil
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

	// 与 PutFile 一致：目录类型冲突 / 墓碑保护
	if err := putTypeConflict(head); err != nil {
		v.mu.Unlock()
		return PutResult{}, err
	}
	if res, ok := putTombstoneGuard(head, base, inHash); ok {
		res.Path = p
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

// PutDir 记录一个空目录。目录没有正文，Hash 为空。
// explicit 表示这是用户明确新建的目录（客户端 folderDirty/create 事件）；
// false 时只允许“普通新建”，不能把服务端刚删除的目录默默推活。
func (v *Vault) PutDir(p, device string, explicit ...bool) (PutResult, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	expl := len(explicit) > 0 && explicit[0]

	head := v.heads[p]
	// 存活文件不能被目录覆盖；存活目录保持幂等，不碰 Updated/Rev
	if head != nil && !head.Deleted && !head.Dir {
		return PutResult{}, ErrTypeConflict
	}
	if head != nil && !head.Deleted && head.Dir {
		return PutResult{Status: "kept", Path: p, Rev: head.Rev}, nil
	}
	if head != nil && head.Deleted && head.Dir && !expl {
		// 目录墓碑优先：没有子项的旧空壳不能靠全量扫描恢复。
		// 例外：里面已经有别的设备写入的存活子项，说明不是旧空壳，按新目录恢复。
		if !v.hasLiveChildrenLocked(p) {
			return PutResult{Status: "deleted-remotely", Path: p, Rev: head.Rev,
				Mtime: head.Mtime}, nil
		}
	}
	if head != nil && head.Deleted && !head.Dir && !expl {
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
