package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func b64(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }

func postFile(t *testing.T, s *Server, vault, path, device, base, content string, mtime int64) (int, jsonMap) {
	t.Helper()
	body, _ := json.Marshal(map[string]any{
		"vault": vault, "path": path, "device": device, "base": base,
		"content_b64": b64(content), "mtime": mtime,
	})
	return doReq(t, s, http.MethodPost, "/v1/file", "test-token", string(body))
}

func TestHTTPFileUploadDeleteFolderRename(t *testing.T) {
	s := newTestServer(t)

	code, out := postFile(t, s, "main", "notes/a.md", "dev", "", "hello", 1000)
	if code != 200 {
		t.Fatalf("create: %d %v", code, out)
	}
	if out["status"] != "created" {
		t.Fatalf("status=%v", out["status"])
	}
	hash, _ := out["hash"].(string)

	// same content + matching base -> kept
	code, out = postFile(t, s, "main", "notes/a.md", "dev", hash, "hello", 1001)
	if code != 200 || out["status"] != "kept" {
		t.Fatalf("kept: %d %v", code, out)
	}

	// fast-forward
	code, out = postFile(t, s, "main", "notes/a.md", "dev", hash, "hello2", 1002)
	if code != 200 || out["status"] != "ok" {
		t.Fatalf("ff: %d %v", code, out)
	}
	hash2, _ := out["hash"].(string)

	// folder
	code, out = doReq(t, s, http.MethodPost, "/v1/folder", "test-token",
		`{"vault":"main","path":"notes","device":"dev","explicit":true}`)
	if code != 200 {
		t.Fatalf("folder: %d %v", code, out)
	}

	// rename
	code, out = doReq(t, s, http.MethodPost, "/v1/rename", "test-token",
		fmt.Sprintf(`{"vault":"main","from":"notes/a.md","to":"notes/b.md","device":"dev"}`))
	if code != 200 {
		t.Fatalf("rename: %d %v", code, out)
	}

	// delete renamed file (need current hash)
	v, _ := s.vault("main")
	h := v.Head("notes/b.md")
	if h == nil || h.Deleted {
		t.Fatalf("renamed head missing: %+v", h)
	}
	code, out = doReq(t, s, http.MethodPost, "/v1/delete", "test-token",
		fmt.Sprintf(`{"vault":"main","path":"notes/b.md","device":"dev","base":"%s"}`, h.Hash))
	if code != 200 {
		t.Fatalf("delete: %d %v", code, out)
	}
	if head := v.Head("notes/b.md"); head == nil || !head.Deleted {
		t.Fatalf("tombstone missing: %+v", head)
	}
	_ = hash2
}

func TestHTTPConflictCopyBothSides(t *testing.T) {
	s := newTestServer(t)
	code, out := postFile(t, s, "main", "c.md", "dev-a", "", "base-line\n", 1000)
	if code != 200 {
		t.Fatalf("create: %d %v", code, out)
	}
	baseHash, _ := out["hash"].(string)

	// device A fast-forward
	code, out = postFile(t, s, "main", "c.md", "dev-a", baseHash, "base-line\nA\n", 2000)
	if code != 200 {
		t.Fatalf("A: %d %v", code, out)
	}

	// device B still on old base with different content -> conflict
	code, out = postFile(t, s, "main", "c.md", "dev-b", baseHash, "base-line\nB\n", 2001)
	if code != 200 {
		t.Fatalf("B: %d %v", code, out)
	}
	if out["status"] != "conflict" {
		t.Fatalf("want conflict, got %v", out)
	}
	cp, _ := out["conflict_path"].(string)
	if cp == "" {
		t.Fatalf("missing conflict_path: %v", out)
	}
	v, _ := s.vault("main")
	if h := v.Head("c.md"); h == nil || h.Deleted {
		t.Fatalf("main gone: %+v", h)
	}
	if h := v.Head(cp); h == nil || h.Deleted {
		t.Fatalf("copy gone: %+v", h)
	}
}

func TestHTTPTombstoneNotResurrected(t *testing.T) {
	s := newTestServer(t)
	code, out := postFile(t, s, "main", "t.md", "dev", "", "v1", 1000)
	if code != 200 {
		t.Fatalf("create: %d %v", code, out)
	}
	hash, _ := out["hash"].(string)
	code, out = doReq(t, s, http.MethodPost, "/v1/delete", "test-token",
		fmt.Sprintf(`{"vault":"main","path":"t.md","device":"dev","base":"%s"}`, hash))
	if code != 200 {
		t.Fatalf("delete: %d %v", code, out)
	}
	code, out = postFile(t, s, "main", "t.md", "old", hash, "v2", 2000)
	if code != 200 {
		t.Fatalf("stale put: %d %v", code, out)
	}
	if out["status"] != "deleted-remotely" {
		t.Fatalf("want deleted-remotely, got %v", out)
	}
}

func TestHTTPChunkedUpload(t *testing.T) {
	s := newTestServer(t)
	content := []byte("chunked-hello-world-0123456789")
	sum := sha256.Sum256(content)
	sha := hex.EncodeToString(sum[:])
	initBody := fmt.Sprintf(
		`{"vault":"main","path":"big.bin","device":"dev","base":"","size":%d,"mtime":1000,"sha256":"%s"}`,
		len(content), sha,
	)
	code, out := doReq(t, s, http.MethodPost, "/v1/upload/init", "test-token", initBody)
	if code != 200 {
		t.Fatalf("init: %d %v", code, out)
	}
	id, _ := out["upload_id"].(string)
	if id == "" {
		t.Fatalf("no upload_id: %v", out)
	}

	req := httptest.NewRequest(http.MethodPost,
		fmt.Sprintf("/v1/upload/chunk?vault=main&id=%s&offset=0", id),
		bytes.NewReader(content))
	req.Header.Set("X-Sync-Token", "test-token")
	req.Header.Set("Content-Type", "application/octet-stream")
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("chunk: %d %s", rec.Code, rec.Body.String())
	}

	code, out = doReq(t, s, http.MethodPost, "/v1/upload/finish", "test-token",
		fmt.Sprintf(`{"vault":"main","id":"%s"}`, id))
	if code != 200 {
		t.Fatalf("finish: %d %v", code, out)
	}
	v, _ := s.vault("main")
	if h := v.Head("big.bin"); h == nil || h.Deleted || h.Size != int64(len(content)) {
		t.Fatalf("head after chunked: %+v out=%v", h, out)
	}
}

func TestHTTPBulkDeleteProtect(t *testing.T) {
	s := newTestServer(t)
	s.bulkDeleteLimit = 2
	s.bulkDeleteWindow = 60
	v, _ := s.vault("main")
	var hashes []string
	for i := 0; i < 3; i++ {
		r, err := v.PutFile(fmt.Sprintf("d%d.md", i), "dev", "", []byte(fmt.Sprintf("x%d", i)), 1000)
		if err != nil {
			t.Fatal(err)
		}
		hashes = append(hashes, r.Hash)
	}
	for i := 0; i < 2; i++ {
		code, out := doReq(t, s, http.MethodPost, "/v1/delete", "test-token",
			fmt.Sprintf(`{"vault":"main","path":"d%d.md","device":"dev","base":"%s"}`, i, hashes[i]))
		if code != 200 {
			t.Fatalf("delete %d: %d %v", i, code, out)
		}
	}
	code, out := doReq(t, s, http.MethodPost, "/v1/delete", "test-token",
		fmt.Sprintf(`{"vault":"main","path":"d2.md","device":"dev","base":"%s"}`, hashes[2]))
	if code != 409 {
		t.Fatalf("want 409 bulk protect, got %d %v", code, out)
	}
	if out["code"] != "batch-delete-protect" {
		t.Fatalf("code: %v", out)
	}
}

func TestPutFileFromPathKeptMatchesPutFile(t *testing.T) {
	v := newTestVault(t)
	r, err := v.PutFile("x.md", "dev", "", []byte("v1"), 1000)
	if err != nil {
		t.Fatal(err)
	}
	src := filepath.Join(t.TempDir(), "x.md")
	if err := os.WriteFile(src, []byte("v1"), 0o644); err != nil {
		t.Fatal(err)
	}
	got, err := v.PutFileFromPath("x.md", "dev", r.Hash, src, 2, 1001)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != "kept" {
		t.Fatalf("want kept, got %+v", got)
	}
}

func TestHTTPManifestAfterOps(t *testing.T) {
	s := newTestServer(t)
	if code, out := postFile(t, s, "main", "m.md", "dev", "", "m", 1); code != 200 {
		t.Fatalf("put: %d %v", code, out)
	}
	code, out := doReq(t, s, http.MethodGet, "/v1/manifest?vault=main&since=0", "test-token", "")
	if code != 200 {
		t.Fatalf("manifest: %d %v", code, out)
	}
	raw, _ := json.Marshal(out["entries"])
	var heads []*Head
	if err := json.Unmarshal(raw, &heads); err != nil {
		t.Fatal(err)
	}
	if len(heads) < 1 {
		t.Fatalf("entries: %+v", heads)
	}
}

// silence unused import if compiler complains in some go versions
var _ = io.EOF
