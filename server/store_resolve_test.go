package main

import "testing"

// “保留服务端版本”时主文件本来就不变，但冲突副本必须一起清掉，
// 否则客户端下一轮会把副本拉回来，冲突记录反复出现。
func TestResolveKeptCleansConflictCopy(t *testing.T) {
	v := newTestVault(t)
	r, err := v.PutFile("notes/a.md", "dev-a", "", []byte("server"), 1000)
	if err != nil || r.Status != "created" {
		t.Fatalf("create main: status=%s err=%v", r.Status, err)
	}
	cp, err := v.PutFile("notes/a.md (conflict iphone 20261209-090000).md", "dev-b", "", []byte("local"), 1000)
	if err != nil || cp.Status != "created" {
		t.Fatalf("create copy: status=%s err=%v", cp.Status, err)
	}

	revBefore := v.Head("notes/a.md").Rev
	res, err := v.Resolve("notes/a.md", "dev-b", r.Hash, "notes/a.md (conflict iphone 20261209-090000).md")
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if res.Status != "resolved" {
		t.Fatalf("status = %s, want resolved", res.Status)
	}
	if res.Rev <= revBefore {
		t.Fatalf("rev not advanced: %d -> %d", revBefore, res.Rev)
	}
	h := v.Head("notes/a.md (conflict iphone 20261209-090000).md")
	if h == nil || !h.Deleted {
		t.Fatalf("conflict copy should be tombstoned, got %+v", h)
	}
	if hm := v.Head("notes/a.md"); hm == nil || hm.Deleted || hm.Hash != r.Hash {
		t.Fatalf("main head should stay on server version, got %+v", hm)
	}
}

// 没有副本可清时仍然是 kept，不能为了清副本白白推进 rev。
func TestResolveKeptWithoutCopyDoesNotBump(t *testing.T) {
	v := newTestVault(t)
	r, err := v.PutFile("notes/b.md", "dev-a", "", []byte("server"), 1000)
	if err != nil {
		t.Fatal(err)
	}
	rev := v.Head("notes/b.md").Rev
	res, err := v.Resolve("notes/b.md", "dev-a", r.Hash, "")
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != "kept" || res.Rev != rev {
		t.Fatalf("status=%s rev=%d, want kept rev=%d", res.Status, res.Rev, rev)
	}
}
