package main

import (
	_ "embed"
	"net/http"
)

//go:embed admin_ui.html
var adminUIHTML []byte

func (s *Server) handleAdminUI(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(adminUIHTML)
}
