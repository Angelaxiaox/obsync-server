package main

import (
	"errors"
	"testing"
)

func mustPutDir(t *testing.T, v *Vault, p string, explicit bool) PutResult {
	t.Helper()
	r, err := v.PutDir(p, "dev-a", explicit)
	if err != nil {
		t.Fatalf("PutDir(%s): %v", p, err)
	}
	return r
}

func mustDelete(t *testing.T, v *Vault, p, base string) PutResult {
	t.Helper()
	r, err := v.Delete(p, "dev-a", base)
	if err != nil {
		t.Fatalf("Delete(%s): %v", p, err)
	}
	return r
}

// 目录删除后，普通全量扫描（explicit=false）不能把空目录墓碑推活。
func TestPutDirOnTombstoneNeedsExplicit(t *testing.T) {
	v := newTestVault(t)
	mustPutDir(t, v, "folder", false)
	mustDelete(t, v, "folder", "")

	r := mustPutDir(t, v, "folder", false)
	if r.Status != "deleted-remotely" {
		t.Fatalf("status=%s, want deleted-remotely", r.Status)
	}
	if h := v.Head("folder"); h == nil || !h.Deleted || !h.Dir {
		t.Fatalf("head should stay a dir tombstone, got %+v", h)
	}

	// 用户明确新建同名目录：允许恢复。
	r = mustPutDir(t, v, "folder", true)
	if r.Status != "restored" {
		t.Fatalf("explicit recreate status=%s, want restored", r.Status)
	}
	if h := v.Head("folder"); h == nil || h.Deleted || !h.Dir {
		t.Fatalf("head should be live dir after explicit recreate, got %+v", h)
	}
}

// 目录墓碑下已经有别的设备写进来的存活文件：说明不是旧空壳，应允许恢复目录。
func TestPutDirOnTombstoneWithLiveChild(t *testing.T) {
	v := newTestVault(t)
	mustPutDir(t, v, "folder", false)
	mustDelete(t, v, "folder", "")

	// 服务端允许先写文件、后补目录 head；这正是风险 L 的场景。
	if _, err := v.PutFile("folder/a.md", "dev-b", "", []byte("a"), 1000); err != nil {
		t.Fatalf("PutFile under deleted dir: %v", err)
	}
	r := mustPutDir(t, v, "folder", false)
	if r.Status != "restored" {
		t.Fatalf("status=%s, want restored because live child exists", r.Status)
	}
}

// 反向类型切换：已删除文件路径上新建目录，必须显式；不能靠全量扫描静默替换。
func TestPutDirOnFileTombstoneNeedsExplicit(t *testing.T) {
	v := newTestVault(t)
	r, err := v.PutFile("item", "dev-a", "", []byte("x"), 1000)
	if err != nil {
		t.Fatal(err)
	}
	mustDelete(t, v, "item", r.Hash)

	if _, err := v.PutDir("item", "dev-a", false); !errors.Is(err, ErrTypeConflict) {
		t.Fatalf("want ErrTypeConflict, got %v", err)
	}
	if r := mustPutDir(t, v, "item", true); r.Status != "restored" {
		t.Fatalf("explicit dir recreate status=%s, want restored", r.Status)
	}
}

// 已删除目录的墓碑不能被同名文件静默替换成文件。
func TestPutFileOnDirTombstoneIsTypeConflict(t *testing.T) {
	v := newTestVault(t)
	mustPutDir(t, v, "folder", false)
	mustDelete(t, v, "folder", "")

	if _, err := v.PutFile("folder", "dev-b", "", []byte("not a dir"), 2000); !errors.Is(err, ErrTypeConflict) {
		t.Fatalf("PutFile over dir tombstone: want ErrTypeConflict, got %v", err)
	}
	if h := v.Head("folder"); h == nil || !h.Deleted || !h.Dir {
		t.Fatalf("dir tombstone should survive, got %+v", h)
	}
}

// 改名墓碑保留 Hash（拦截旧设备重传），但 Mtime=0，不进“最近删除”，也不参与移动识别。
func TestRenameTombstoneKeepsHashButStaysHidden(t *testing.T) {
	v := newTestVault(t)
	r, err := v.PutFile("old.md", "dev", "", []byte("v1"), 1000)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := v.Rename("old.md", "new.md", "dev"); err != nil {
		t.Fatal(err)
	}
	h := v.Head("old.md")
	if h == nil || !h.Deleted || h.Hash != r.Hash || h.Mtime != 0 {
		t.Fatalf("rename tombstone = %+v, want deleted with hash %s and mtime 0", h, r.Hash)
	}
	for _, d := range v.Deleted() {
		if d.Path == "old.md" {
			t.Fatalf("rename tombstone must not appear in deleted list")
		}
	}
	// 旧设备拿改名前那一版重传：必须被墓碑保护拦下。
	put, err := v.PutFile("old.md", "dev-old", r.Hash, []byte("v1"), 1000)
	if err != nil || put.Status != "deleted-remotely" {
		t.Fatalf("stale reupload status=%s err=%v, want deleted-remotely", put.Status, err)
	}
	// 用户明确新建同名文件（base 为空、内容不同）仍允许。
	put, err = v.PutFile("old.md", "dev-new", "", []byte("fresh"), 3000)
	if err != nil || put.Status != "restored" {
		t.Fatalf("fresh recreate status=%s err=%v, want restored", put.Status, err)
	}
}

// 整目录恢复不能把“改名留下的旧路径墓碑”一起复活。
func TestRestoreDirSkipsRenameTombstones(t *testing.T) {
	v := newTestVault(t)
	mustPutDir(t, v, "d", false)
	if _, err := v.PutFile("d/a.md", "dev", "", []byte("a"), 1000); err != nil {
		t.Fatal(err)
	}
	// 把 d/a.md 改名成 d/b.md：a.md 留下 Hash 非空、Mtime=0 的改名墓碑。
	if _, err := v.Rename("d/a.md", "d/b.md", "dev"); err != nil {
		t.Fatal(err)
	}
	// 删掉 b.md 和目录 d，制造真正的删除墓碑。
	b := v.Head("d/b.md")
	mustDelete(t, v, "d/b.md", b.Hash)
	mustDelete(t, v, "d", "")

	if _, err := v.RestoreDir("d", "dev"); err != nil {
		t.Fatalf("RestoreDir: %v", err)
	}
	if h := v.Head("d/a.md"); h == nil || !h.Deleted {
		t.Fatalf("renamed-away old path must stay deleted, got %+v", h)
	}
	if h := v.Head("d/b.md"); h == nil || h.Deleted {
		t.Fatalf("normally deleted child should be restored, got %+v", h)
	}
}

func TestPathStatusReportsTombstoneAndLiveChildren(t *testing.T) {
	v := newTestVault(t)
	mustPutDir(t, v, "live", false)
	if _, err := v.PutFile("live/a.md", "dev", "", []byte("a"), 1000); err != nil {
		t.Fatal(err)
	}
	mustPutDir(t, v, "gone", false)
	mustDelete(t, v, "gone", "")
	// 已删除目录下仍有存活文件（风险 L 的服务器状态）。
	if _, err := v.PutFile("gone/a.md", "dev2", "", []byte("a"), 2000); err != nil {
		t.Fatal(err)
	}
	// 没有目录 head、但有文件：absent + has_live_children。
	if _, err := v.PutFile("orphan/a.md", "dev", "", []byte("a"), 3000); err != nil {
		t.Fatal(err)
	}

	rev, _, got := v.PathStatus([]string{"live", "live/a.md", "gone", "orphan", "missing", "live"})
	if rev <= 0 || len(got) != 6 {
		t.Fatalf("rev=%d len=%d", rev, len(got))
	}
	if got[0].Status != "live" || !got[0].Dir || !got[0].HasLiveChildren || !got[0].HasLiveFiles {
		t.Fatalf("live dir = %+v", got[0])
	}
	if got[1].Status != "live" || got[1].Dir || got[1].HasLiveChildren {
		t.Fatalf("live file = %+v", got[1])
	}
	if got[2].Status != "deleted" || !got[2].Dir || !got[2].HasLiveChildren {
		t.Fatalf("deleted dir = %+v", got[2])
	}
	if got[3].Status != "absent" || got[3].Dir || !got[3].HasLiveChildren {
		t.Fatalf("absent with live child = %+v", got[3])
	}
	if got[4].Status != "absent" || got[4].HasLiveChildren || got[4].HasLiveFiles {
		t.Fatalf("missing = %+v", got[4])
	}
	if got[5].Path != "live" || got[5].Status != "live" {
		t.Fatalf("duplicate entry not preserved: %+v", got[5])
	}
}
