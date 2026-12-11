package main

import (
	"strings"
	"testing"
)

func TestNormalizePathStripsAllLeadingSlashes(t *testing.T) {
	for _, in := range []string{"//foo/bar.md", "///a/b.md", "/note.md"} {
		got, err := normalizePath(in)
		if err != nil {
			t.Fatalf("%q: %v", in, err)
		}
		if strings.HasPrefix(got, "/") {
			t.Fatalf("%q -> %q，仍带前导斜杠", in, got)
		}
	}
}

// 目录改名在子项冲突时不能推进 rev，否则会留下 rev 空洞。
func TestRenameDirConflictDoesNotBumpRev(t *testing.T) {
	v := newTestVault(t)
	if _, err := v.PutDir("d", "dev-a", false); err != nil {
		t.Fatal(err)
	}
	if _, err := v.PutFile("d/a.md", "dev-a", "", []byte("a"), 1000); err != nil {
		t.Fatal(err)
	}
	// 只建文件、不建 e 目录：让 Rename 走到“子项冲突”分支，而不是顶层目录冲突
	if _, err := v.PutFile("e/a.md", "dev-a", "", []byte("b"), 1000); err != nil {
		t.Fatal(err)
	}
	if h := v.Head("e"); h != nil && !h.Deleted {
		t.Fatalf("测试前提不成立：e 已经是目录 head")
	}
	before := v.rev
	res, err := v.Rename("d", "e", "dev-a")
	if err != nil {
		t.Fatal(err)
	}
	if res.Status != "conflict" {
		t.Fatalf("status = %s, want conflict", res.Status)
	}
	if v.rev != before {
		t.Fatalf("rev bumped on conflict: %d -> %d", before, v.rev)
	}
}
