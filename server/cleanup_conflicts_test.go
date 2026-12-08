package main

import "testing"

func TestConflictMainPath(t *testing.T) {
	cases := []struct {
		in   string
		want string
		ok   bool
	}{
		{"005-昭公五年.md", "", false},
		{"005-昭公五年 (conflict iphone 20261206-221256).md", "005-昭公五年.md", true},
		{"dir/005-昭公五年 (conflict iphone 20261206-221256-2).md", "dir/005-昭公五年.md", true},
		{"dir/无扩展名 (conflict iPad 20261207-010203)", "dir/无扩展名", true},
		{"dir/a (conflict iphone 2026120-221256).md", "", false},
	}
	for _, c := range cases {
		got, ok := ConflictMainPath(c.in)
		if ok != c.ok || got != c.want {
			t.Fatalf("ConflictMainPath(%q) = %q,%v want %q,%v", c.in, got, ok, c.want, c.ok)
		}
	}
}

func TestCleanupExactConflictCopies(t *testing.T) {
	v := newTestVault(t)
	put := func(p, body string, mtime int64) {
		t.Helper()
		if _, err := v.PutFile(p, "dev", "", []byte(body), mtime); err != nil {
			t.Fatalf("put %s: %v", p, err)
		}
	}
	put("a.md", "same", 1000)
	put("a (conflict iphone 20261206-221256).md", "same", 2000)
	put("b.md", "main", 1000)
	put("b (conflict iphone 20261206-221256).md", "different", 2000)
	put("orphan (conflict iphone 20261206-221256).md", "only copy", 2000)

	found, removed, kept, samples, err := v.CleanupExactConflictCopies("cleanup-conflicts", false)
	if err != nil {
		t.Fatal(err)
	}
	if found != 1 || removed != 0 || kept != 2 {
		t.Fatalf("dry-run: found=%d removed=%d kept=%d", found, removed, kept)
	}
	if len(samples) != 1 || samples[0] != "a (conflict iphone 20261206-221256).md" {
		t.Fatalf("samples=%v", samples)
	}
	if h := v.Head("a (conflict iphone 20261206-221256).md"); h == nil || h.Deleted {
		t.Fatal("dry-run must not delete")
	}

	found, removed, kept, _, err = v.CleanupExactConflictCopies("cleanup-conflicts", true)
	if err != nil {
		t.Fatal(err)
	}
	if found != 1 || removed != 1 || kept != 2 {
		t.Fatalf("apply: found=%d removed=%d kept=%d", found, removed, kept)
	}
	if h := v.Head("a (conflict iphone 20261206-221256).md"); h == nil || !h.Deleted {
		t.Fatal("exact duplicate should be a tombstone")
	}
	if h := v.Head("a.md"); h == nil || h.Deleted {
		t.Fatal("main file must stay live")
	}
	if h := v.Head("b (conflict iphone 20261206-221256).md"); h == nil || h.Deleted {
		t.Fatal("different copy must be kept")
	}
	if h := v.Head("orphan (conflict iphone 20261206-221256).md"); h == nil || h.Deleted {
		t.Fatal("orphan copy must be kept")
	}
}
