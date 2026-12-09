package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// epoch 首次建库生成，重启不变
func TestEpochStableAcrossReload(t *testing.T) {
	dir := t.TempDir()
	v, err := LoadVault(dir)
	if err != nil {
		t.Fatalf("LoadVault: %v", err)
	}
	e1 := v.Epoch()
	if e1 == "" {
		t.Fatal("epoch 为空")
	}
	if _, err := v.PutFile("a.md", "dev", "", []byte("x"), 1000); err != nil {
		t.Fatalf("put: %v", err)
	}
	if v.db != nil {
		v.db.close()
	}
	v2, err := LoadVault(dir)
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	defer func() {
		if v2.db != nil {
			v2.db.close()
		}
	}()
	if v2.Epoch() != e1 {
		t.Fatalf("重启后 epoch 变化: %s -> %s", e1, v2.Epoch())
	}
}

// 重建同名库（索引被清掉）必须得到新 epoch
func TestEpochChangesOnRebuild(t *testing.T) {
	dir := t.TempDir()
	v, err := LoadVault(dir)
	if err != nil {
		t.Fatalf("LoadVault: %v", err)
	}
	e1 := v.Epoch()
	if v.db != nil {
		v.db.close()
	}
	os.Remove(filepath.Join(dir, "state.db"))
	os.Remove(filepath.Join(dir, "index.json"))
	v2, err := LoadVault(dir)
	if err != nil {
		t.Fatalf("rebuild: %v", err)
	}
	defer func() {
		if v2.db != nil {
			v2.db.close()
		}
	}()
	if v2.Epoch() == e1 {
		t.Fatal("重建库后 epoch 应变化")
	}
}

// GC 移除墓碑：min_visible_rev 取被移除墓碑的最大 rev，单调递增，重启不丢
func TestGCMinVisibleRev(t *testing.T) {
	dir := t.TempDir()
	v, err := LoadVault(dir)
	if err != nil {
		t.Fatalf("LoadVault: %v", err)
	}
	put := func(p, content string) string {
		r, err := v.PutFile(p, "dev", "", []byte(content), 1000)
		if err != nil {
			t.Fatalf("put %s: %v", p, err)
		}
		return r.Hash
	}
	ha := put("a.md", "a")
	hb := put("b.md", "b")
	hc := put("c.md", "c")

	del := func(p, base string) int64 {
		r, err := v.Delete(p, "dev", base)
		if err != nil || r.Status != "deleted" {
			t.Fatalf("delete %s: status=%s err=%v", p, r.Status, err)
		}
		return r.Rev
	}
	revA := del("a.md", ha)
	revB := del("b.md", hb)
	if revB <= revA {
		t.Fatalf("rev 应递增: %d -> %d", revA, revB)
	}

	// 把两条墓碑老化到 365 天保留期之外
	v.mu.Lock()
	old := time.Now().AddDate(0, 0, -400).Unix()
	v.heads["a.md"].Updated = old
	v.heads["b.md"].Updated = old
	v.mu.Unlock()

	v.GC(30, 90)
	if got := v.MinVisibleRev(); got != revB {
		t.Fatalf("min_visible_rev 应为被移除墓碑的最大 rev %d，得到 %d", revB, got)
	}
	if v.Head("c.md") == nil {
		t.Fatal("存活文件 c.md 不应被 GC")
	}

	// 再删 c 并老化：min_visible_rev 单调前进到 revC
	revC := del("c.md", hc)
	v.mu.Lock()
	v.heads["c.md"].Updated = old
	v.mu.Unlock()
	v.GC(30, 90)
	if got := v.MinVisibleRev(); got != revC {
		t.Fatalf("min_visible_rev 应前进到 %d，得到 %d", revC, got)
	}

	// 重启后不丢
	if v.db != nil {
		v.db.close()
	}
	v2, err := LoadVault(dir)
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	defer func() {
		if v2.db != nil {
			v2.db.close()
		}
	}()
	if got := v2.MinVisibleRev(); got != revC {
		t.Fatalf("重启后 min_visible_rev 丢失: 期望 %d，得到 %d", revC, got)
	}
}

// 没有墓碑被移除时 min_visible_rev 保持 0，不影响正常增量
func TestGCNoTombstoneKeepsZero(t *testing.T) {
	v := newTestVault(t)
	if _, err := v.PutFile("a.md", "dev", "", []byte("a"), 1000); err != nil {
		t.Fatalf("put: %v", err)
	}
	v.GC(30, 90)
	if got := v.MinVisibleRev(); got != 0 {
		t.Fatalf("无墓碑移除时 min_visible_rev 应为 0，得到 %d", got)
	}
}
