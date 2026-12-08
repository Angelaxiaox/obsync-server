package main

import (
	"os"
	"path/filepath"
	"testing"
)

func newTestVault(t *testing.T) *Vault {
	t.Helper()
	v, err := LoadVault(t.TempDir())
	if err != nil {
		t.Fatalf("LoadVault: %v", err)
	}
	t.Cleanup(func() {
		if v.db != nil {
			v.db.close()
		}
	})
	return v
}

// 旧设备拿删除前的那一版回来，不能把墓碑推活；用户显式重建才允许恢复。
func TestPutOnTombstone(t *testing.T) {
	v := newTestVault(t)
	r, err := v.PutFile("notes/a.md", "dev-a", "", []byte("v1"), 1000)
	if err != nil || r.Status != "created" {
		t.Fatalf("create: status=%s err=%v", r.Status, err)
	}
	h1 := r.Hash

	d, err := v.Delete("notes/a.md", "dev-a", h1)
	if err != nil || d.Status != "deleted" {
		t.Fatalf("delete: status=%s err=%v", d.Status, err)
	}

	// 基于被删版本改出来的新内容：拒绝复活
	r2, err := v.PutFile("notes/a.md", "old-device", h1, []byte("v2 from old device"), 2000)
	if err != nil {
		t.Fatalf("put stale: %v", err)
	}
	if r2.Status != "deleted-remotely" {
		t.Fatalf("want deleted-remotely, got %s", r2.Status)
	}
	if h := v.Head("notes/a.md"); h == nil || !h.Deleted || h.Hash != h1 {
		t.Fatalf("head should stay tombstone, got %+v", h)
	}

	// 内容和墓碑本体一致：也不当作恢复，客户端应跟随删除
	r3, err := v.PutFile("notes/a.md", "old-device", h1, []byte("v1"), 1000)
	if err != nil || r3.Status != "deleted-remotely" {
		t.Fatalf("put same: status=%s err=%v", r3.Status, err)
	}

	// 用户删除后显式重建（base 为空）：允许 restored
	r4, err := v.PutFile("notes/a.md", "dev-b", "", []byte("recreated"), 3000)
	if err != nil || r4.Status != "restored" {
		t.Fatalf("put recreate: status=%s err=%v", r4.Status, err)
	}
	if h := v.Head("notes/a.md"); h == nil || h.Deleted || h.Hash != r4.Hash {
		t.Fatalf("head should be live after recreate, got %+v", h)
	}
}

// 分片上传走的是 PutFileFromPath，墓碑守卫必须同样生效。
func TestPutFromPathOnTombstone(t *testing.T) {
	v := newTestVault(t)
	r, err := v.PutFile("big/a.md", "dev-a", "", []byte("v1"), 1000)
	if err != nil || r.Status != "created" {
		t.Fatalf("create: status=%s err=%v", r.Status, err)
	}
	if _, err := v.Delete("big/a.md", "dev-a", r.Hash); err != nil {
		t.Fatal(err)
	}

	src := filepath.Join(t.TempDir(), "incoming.md")
	if err := os.WriteFile(src, []byte("v2 from old device"), 0o644); err != nil {
		t.Fatal(err)
	}
	got, err := v.PutFileFromPath("big/a.md", "old-device", r.Hash, src, int64(len("v2 from old device")), 2000)
	if err != nil {
		t.Fatalf("PutFileFromPath: %v", err)
	}
	if got.Status != "deleted-remotely" {
		t.Fatalf("want deleted-remotely, got %s", got.Status)
	}
	if h := v.Head("big/a.md"); h == nil || !h.Deleted {
		t.Fatalf("head should stay tombstone, got %+v", h)
	}
}

// 改名留下的墓碑 Hash 为空，不能把“在旧路径新建同名文件”误判成旧设备复活。
func TestPutOnRenameTombstone(t *testing.T) {
	v := newTestVault(t)
	if _, err := v.PutFile("old.md", "dev", "", []byte("v1"), 1000); err != nil {
		t.Fatal(err)
	}
	if _, err := v.Rename("old.md", "new.md", "dev"); err != nil {
		t.Fatal(err)
	}
	r, err := v.PutFile("old.md", "dev2", "", []byte("fresh"), 2000)
	if err != nil {
		t.Fatal(err)
	}
	if r.Status != "restored" {
		t.Fatalf("recreate after rename: status=%s", r.Status)
	}
}
