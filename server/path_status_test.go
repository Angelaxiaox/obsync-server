package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func byPath(entries []PathStatusEntry) map[string]PathStatusEntry {
	out := make(map[string]PathStatusEntry, len(entries))
	for _, e := range entries {
		out[e.Path] = e
	}
	return out
}

func TestPathStatusLiveDeletedAbsent(t *testing.T) {
	v := newTestVault(t)
	live, err := v.PutFile("notes/a.md", "dev", "", []byte("hello"), 1000)
	if err != nil {
		t.Fatal(err)
	}
	gone, err := v.PutFile("notes/gone.md", "dev", "", []byte("bye"), 1000)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := v.Delete("notes/gone.md", "dev", gone.Hash); err != nil {
		t.Fatal(err)
	}

	_, _, entries := v.PathStatus([]string{"notes/a.md", "notes/gone.md", "notes/missing.md"})
	got := byPath(entries)

	a := got["notes/a.md"]
	if a.Status != pathStatusLive || a.Deleted || a.Dir {
		t.Fatalf("live: %+v", a)
	}
	if a.Hash != live.Hash || a.Rev != live.Rev {
		t.Fatalf("live hash/rev: %+v want hash=%s rev=%d", a, live.Hash, live.Rev)
	}

	g := got["notes/gone.md"]
	if g.Status != pathStatusDeleted || !g.Deleted {
		t.Fatalf("tombstone: %+v", g)
	}
	if g.Hash != gone.Hash {
		t.Fatalf("tombstone should keep hash, got %+v", g)
	}

	m := got["notes/missing.md"]
	if m.Status != pathStatusAbsent || m.Hash != "" || m.Deleted {
		t.Fatalf("absent: %+v", m)
	}
}

func TestPathStatusLiveFilesUnderDir(t *testing.T) {
	v := newTestVault(t)
	if _, err := v.PutDir("archive", "dev"); err != nil {
		t.Fatal(err)
	}
	if _, err := v.PutFile("archive/a.md", "dev", "", []byte("a"), 1000); err != nil {
		t.Fatal(err)
	}
	if _, err := v.PutDir("archive/sub", "dev"); err != nil {
		t.Fatal(err)
	}
	if _, err := v.PutFile("archive/sub/b.md", "dev", "", []byte("b"), 1000); err != nil {
		t.Fatal(err)
	}
	dead, err := v.PutFile("archive/dead.md", "dev", "", []byte("x"), 1000)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := v.Delete("archive/dead.md", "dev", dead.Hash); err != nil {
		t.Fatal(err)
	}

	_, _, entries := v.PathStatus([]string{"archive", "archive/sub", "archive/a.md"})
	got := byPath(entries)

	ar := got["archive"]
	if ar.Status != pathStatusLive || !ar.Dir {
		t.Fatalf("archive: %+v", ar)
	}
	if !ar.HasLiveFiles || ar.LiveFileCount != 2 {
		t.Fatalf("archive live files: %+v", ar)
	}
	// 两个存活文件 + 一个存活子目录；墓碑不算
	if !ar.HasLiveChildren || ar.LiveChildCount != 3 {
		t.Fatalf("archive live children: %+v", ar)
	}

	sub := got["archive/sub"]
	if !sub.HasLiveFiles || sub.LiveFileCount != 1 {
		t.Fatalf("sub live files: %+v", sub)
	}

	file := got["archive/a.md"]
	if file.HasLiveFiles || file.LiveFileCount != 0 {
		t.Fatalf("file itself must not count as its own descendant: %+v", file)
	}
}

func TestPathStatusAbsentDirStillReportsLiveFiles(t *testing.T) {
	v := newTestVault(t)
	// PutFile 不会给父路径立目录 head
	if _, err := v.PutFile("loose/a.md", "dev", "", []byte("a"), 1000); err != nil {
		t.Fatal(err)
	}
	_, _, entries := v.PathStatus([]string{"loose"})
	e := entries[0]
	if e.Status != pathStatusAbsent {
		t.Fatalf("status=%s, want absent", e.Status)
	}
	if !e.HasLiveFiles || e.LiveFileCount != 1 {
		t.Fatalf("absent dir with live child: %+v", e)
	}
}

func TestPathStatusPrefixDoesNotMatchSibling(t *testing.T) {
	v := newTestVault(t)
	if _, err := v.PutFile("ab.md", "dev", "", []byte("x"), 1000); err != nil {
		t.Fatal(err)
	}
	if _, err := v.PutFile("a/b.md", "dev", "", []byte("y"), 1000); err != nil {
		t.Fatal(err)
	}
	_, _, entries := v.PathStatus([]string{"a", "ab"})
	got := byPath(entries)
	if got["a"].LiveFileCount != 1 {
		t.Fatalf("a: %+v", got["a"])
	}
	if got["ab"].Status != pathStatusAbsent || got["ab"].HasLiveFiles {
		t.Fatalf("ab must not match ab.md: %+v", got["ab"])
	}
}

func TestPathStatusEmptyDirNoLiveFiles(t *testing.T) {
	v := newTestVault(t)
	if _, err := v.PutDir("empty", "dev"); err != nil {
		t.Fatal(err)
	}
	if _, err := v.PutDir("empty/nested", "dev"); err != nil {
		t.Fatal(err)
	}
	_, _, entries := v.PathStatus([]string{"empty"})
	e := entries[0]
	if e.HasLiveFiles || e.LiveFileCount != 0 {
		t.Fatalf("empty dirs are not files: %+v", e)
	}
	if !e.HasLiveChildren || e.LiveChildCount != 1 {
		t.Fatalf("nested live dir should count as child: %+v", e)
	}
}

func TestPathStatusDoesNotMutate(t *testing.T) {
	v := newTestVault(t)
	if _, err := v.PutFile("a.md", "dev", "", []byte("x"), 1000); err != nil {
		t.Fatal(err)
	}
	before := v.Rev()
	v.PathStatus([]string{"a.md", "missing.md"})
	if v.Rev() != before {
		t.Fatalf("rev changed: %d -> %d", before, v.Rev())
	}
	if h := v.Head("missing.md"); h != nil {
		t.Fatalf("absent query must not create a head, got %+v", h)
	}
}

func TestPathStatusRenameTombstoneIsDeleted(t *testing.T) {
	v := newTestVault(t)
	if _, err := v.PutFile("old.md", "dev", "", []byte("v1"), 1000); err != nil {
		t.Fatal(err)
	}
	if _, err := v.Rename("old.md", "new.md", "dev"); err != nil {
		t.Fatal(err)
	}
	_, _, entries := v.PathStatus([]string{"old.md", "new.md"})
	got := byPath(entries)
	if got["old.md"].Status != pathStatusDeleted {
		t.Fatalf("rename source: %+v", got["old.md"])
	}
	if got["new.md"].Status != pathStatusLive {
		t.Fatalf("rename dest: %+v", got["new.md"])
	}
}

func TestPathStatusPreservesRequestOrder(t *testing.T) {
	v := newTestVault(t)
	_, _, entries := v.PathStatus([]string{"z.md", "a.md", "z.md"})
	if len(entries) != 3 {
		t.Fatalf("len=%d", len(entries))
	}
	if entries[0].Path != "z.md" || entries[1].Path != "a.md" || entries[2].Path != "z.md" {
		t.Fatalf("order: %+v", entries)
	}
}

func newTestServer(t *testing.T) *Server {
	t.Helper()
	s := NewServer(t.TempDir(), "test-token")
	t.Cleanup(func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		for _, v := range s.vaults {
			if v.db != nil {
				v.db.close()
			}
		}
	})
	return s
}

type jsonMap map[string]any

func doReq(t *testing.T, s *Server, method, path, token, body string) (int, jsonMap) {
	t.Helper()
	var rdr io.Reader
	if body != "" {
		rdr = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, path, rdr)
	if token != "" {
		req.Header.Set("X-Sync-Token", token)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, req)
	var out jsonMap
	b := rec.Body.Bytes()
	if len(bytes.TrimSpace(b)) > 0 {
		if err := json.Unmarshal(b, &out); err != nil {
			t.Fatalf("json: %v body=%s", err, b)
		}
	}
	return rec.Code, out
}

func TestPathStatusHTTPAuthAndMethod(t *testing.T) {
	s := newTestServer(t)
	body := `{"vault":"v","paths":["a.md"]}`

	code, out := doReq(t, s, http.MethodPost, "/v1/path-status", "", body)
	if code != http.StatusUnauthorized {
		t.Fatalf("no token: %d %v", code, out)
	}

	code, out = doReq(t, s, http.MethodPost, "/v1/path-status", "wrong", body)
	if code != http.StatusUnauthorized {
		t.Fatalf("bad token: %d %v", code, out)
	}

	code, out = doReq(t, s, http.MethodGet, "/v1/path-status?vault=v&path=a.md", "test-token", "")
	if code != http.StatusMethodNotAllowed {
		t.Fatalf("GET: %d %v", code, out)
	}
}

func TestPathStatusHTTPBatch(t *testing.T) {
	s := newTestServer(t)
	v, err := s.vault("notes")
	if err != nil {
		t.Fatal(err)
	}
	live, err := v.PutFile("keep.md", "dev", "", []byte("keep"), 1000)
	if err != nil {
		t.Fatal(err)
	}
	gone, err := v.PutFile("gone.md", "dev", "", []byte("gone"), 1000)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := v.Delete("gone.md", "dev", gone.Hash); err != nil {
		t.Fatal(err)
	}
	if _, err := v.PutDir("folder", "dev"); err != nil {
		t.Fatal(err)
	}
	if _, err := v.PutFile("folder/child.md", "dev", "", []byte("c"), 1000); err != nil {
		t.Fatal(err)
	}

	revBefore := v.Rev()
	code, out := doReq(t, s, http.MethodPost, "/v1/path-status", "test-token", `{
		"vault":"notes",
		"paths":["keep.md","gone.md","missing.md","folder","//folder/child.md","folder\\child.md"]
	}`)
	if code != 200 {
		t.Fatalf("status %d %v", code, out)
	}
	if v.Rev() != revBefore {
		t.Fatalf("HTTP lookup mutated rev")
	}
	if out["vault_epoch"] != v.Epoch() {
		t.Fatalf("epoch: %v", out["vault_epoch"])
	}
	raw, _ := json.Marshal(out["entries"])
	var entries []PathStatusEntry
	if err := json.Unmarshal(raw, &entries); err != nil {
		t.Fatal(err)
	}
	if len(entries) != 6 {
		t.Fatalf("len=%d entries=%+v", len(entries), entries)
	}
	if entries[0].Status != "live" || entries[0].Hash != live.Hash {
		t.Fatalf("keep: %+v", entries[0])
	}
	if entries[1].Status != "deleted" || !entries[1].Deleted {
		t.Fatalf("gone: %+v", entries[1])
	}
	if entries[2].Status != "absent" {
		t.Fatalf("missing: %+v", entries[2])
	}
	if entries[3].Status != "live" || !entries[3].Dir || !entries[3].HasLiveFiles || entries[3].LiveFileCount != 1 {
		t.Fatalf("folder: %+v", entries[3])
	}
	if entries[4].Path != "folder/child.md" || entries[4].Status != "live" {
		t.Fatalf("leading slashes: %+v", entries[4])
	}
	if entries[5].Path != "folder/child.md" || entries[5].Status != "live" {
		t.Fatalf("backslash: %+v", entries[5])
	}
}

func TestPathStatusHTTPRejectsBadInput(t *testing.T) {
	s := newTestServer(t)

	code, out := doReq(t, s, http.MethodPost, "/v1/path-status", "test-token", `{
		"vault":"notes","paths":["../etc/passwd"]
	}`)
	if code != 400 {
		t.Fatalf("traversal: %d %v", code, out)
	}

	code, out = doReq(t, s, http.MethodPost, "/v1/path-status", "test-token", `{
		"vault":"","paths":["a.md"]
	}`)
	if code != 400 {
		t.Fatalf("empty vault: %d %v", code, out)
	}

	code, out = doReq(t, s, http.MethodPost, "/v1/path-status", "test-token", `{not json`)
	if code != 400 {
		t.Fatalf("bad json: %d %v", code, out)
	}

	code, out = doReq(t, s, http.MethodPost, "/v1/path-status", "test-token", `{"vault":"notes","paths":[]}`)
	if code != 200 {
		t.Fatalf("empty paths: %d %v", code, out)
	}
	raw, _ := json.Marshal(out["entries"])
	var entries []PathStatusEntry
	if err := json.Unmarshal(raw, &entries); err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("empty paths should return no entries: %+v", entries)
	}
}

func TestPathStatusHTTPTooManyPaths(t *testing.T) {
	s := newTestServer(t)
	paths := make([]string, maxPathStatusPaths+1)
	for i := range paths {
		paths[i] = "p.md"
	}
	body, err := json.Marshal(pathStatusReq{Vault: "notes", Paths: paths})
	if err != nil {
		t.Fatal(err)
	}
	code, out := doReq(t, s, http.MethodPost, "/v1/path-status", "test-token", string(body))
	if code != 400 {
		t.Fatalf("too many: %d %v", code, out)
	}
}

func TestPathStatusHTTPOldManifestUnchanged(t *testing.T) {
	s := newTestServer(t)
	v, err := s.vault("notes")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := v.PutFile("a.md", "dev", "", []byte("a"), 1000); err != nil {
		t.Fatal(err)
	}
	code, out := doReq(t, s, http.MethodGet, "/v1/manifest?vault=notes&since=0", "test-token", "")
	if code != 200 {
		t.Fatalf("manifest: %d %v", code, out)
	}
	raw, _ := json.Marshal(out["entries"])
	var heads []*Head
	if err := json.Unmarshal(raw, &heads); err != nil {
		t.Fatal(err)
	}
	if len(heads) != 1 || heads[0].Path != "a.md" {
		t.Fatalf("manifest entries: %+v", heads)
	}
}
