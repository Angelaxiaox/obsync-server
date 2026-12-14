package main

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
)

func b64e(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }

func TestE2EMultiDeviceSequence(t *testing.T) {
	s := newTestServer(t)

	code, out := doReq(t, s, http.MethodPost, "/v1/file", "test-token",
		fmt.Sprintf(`{"vault":"main","path":"shared.md","device":"A","base":"","content_b64":"%s","mtime":1000}`, b64e("line1\n")))
	if code != 200 || out["status"] != "created" {
		t.Fatalf("A create: %d %v", code, out)
	}
	base := out["hash"].(string)

	code2, out2 := doReq(t, s, http.MethodPost, "/v1/file", "test-token",
		fmt.Sprintf(`{"vault":"main","path":"shared.md","device":"A","base":"%s","content_b64":"%s","mtime":2001}`, base, b64e("line1\nA\n")))
	if code2 != 200 {
		t.Fatalf("A ff: %d %v", code2, out2)
	}

	code, out = doReq(t, s, http.MethodPost, "/v1/file", "test-token",
		fmt.Sprintf(`{"vault":"main","path":"shared.md","device":"B","base":"%s","content_b64":"%s","mtime":2002}`, base, b64e("line1\nB\n")))
	if code != 200 || out["status"] != "conflict" {
		t.Fatalf("B conflict: %d %v", code, out)
	}
	cp := out["conflict_path"].(string)

	body, _ := json.Marshal(map[string]any{"vault": "main", "paths": []string{"shared.md", cp, "gone.md"}})
	code, out = doReq(t, s, http.MethodPost, "/v1/path-status", "test-token", string(body))
	if code != 200 {
		t.Fatalf("path-status: %d %v", code, out)
	}

	code, out = doReq(t, s, http.MethodPost, "/v1/folder", "test-token", `{"vault":"main","path":"proj","device":"A","explicit":true}`)
	if code != 200 {
		t.Fatalf("folder: %d %v", code, out)
	}
	code, out = doReq(t, s, http.MethodPost, "/v1/file", "test-token",
		fmt.Sprintf(`{"vault":"main","path":"proj/a.md","device":"A","base":"","content_b64":"%s","mtime":1}`, b64e("x")))
	if code != 200 {
		t.Fatalf("file in dir: %d %v", code, out)
	}
	h := out["hash"].(string)
	code, out = doReq(t, s, http.MethodPost, "/v1/delete", "test-token",
		fmt.Sprintf(`{"vault":"main","path":"proj/a.md","device":"A","base":"%s"}`, h))
	if code != 200 {
		t.Fatalf("del file: %d %v", code, out)
	}

	code, out = doReq(t, s, http.MethodPost, "/v1/file", "test-token",
		fmt.Sprintf(`{"vault":"main","path":"old.md","device":"A","base":"","content_b64":"%s","mtime":1}`, b64e("r")))
	if code != 200 {
		t.Fatalf("old: %d %v", code, out)
	}
	code, out = doReq(t, s, http.MethodPost, "/v1/rename", "test-token", `{"vault":"main","from":"old.md","to":"new.md","device":"A"}`)
	if code != 200 {
		t.Fatalf("rename: %d %v", code, out)
	}

	v, _ := s.vault("main")
	if v.Head("new.md") == nil || v.Head("new.md").Deleted {
		t.Fatalf("rename head missing")
	}
	if v.Head("shared.md") == nil || v.Head("shared.md").Deleted {
		t.Fatalf("shared gone")
	}
	if v.Head(cp) == nil {
		t.Fatalf("conflict copy missing")
	}
}
