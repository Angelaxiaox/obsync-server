package main

import (
	"strings"
	"testing"
)

func mustMerge(t *testing.T, ours, base, theirs string) (string, int) {
	t.Helper()
	got, conflicts, err := threeWayMerge([]byte(ours), []byte(base), []byte(theirs))
	if err != nil {
		t.Fatalf("threeWayMerge error: %v", err)
	}
	return string(got), conflicts
}

func TestThreeWayMergeCRLFvsLF(t *testing.T) {
	got, conflicts := mustMerge(t, "a\r\nb\r\n", "a\r\nb\r\n", "a\nb\n")
	if conflicts != 0 {
		t.Fatalf("conflicts=%d, want 0", conflicts)
	}
	if got != "a\nb\n" {
		t.Fatalf("got=%q, want LF normalized", got)
	}
}

func TestThreeWayMergeBOMOnly(t *testing.T) {
	got, conflicts := mustMerge(t, "\ufeffa\nb\n", "a\nb\n", "a\nb\n")
	if conflicts != 0 {
		t.Fatalf("conflicts=%d, want 0", conflicts)
	}
	if got != "a\nb\n" {
		t.Fatalf("got=%q, want BOM stripped", got)
	}
}

func TestThreeWayMergeFastForward(t *testing.T) {
	got, conflicts := mustMerge(t, "a\nB\n", "a\nb\n", "a\nb\n")
	if conflicts != 0 {
		t.Fatalf("conflicts=%d, want 0", conflicts)
	}
	if got != "a\nB\n" {
		t.Fatalf("got=%q, want ours", got)
	}
}

func TestThreeWayMergeRealConflict(t *testing.T) {
	got, conflicts := mustMerge(t, "a\nB\n", "a\nb\n", "a\nC\n")
	if conflicts != 1 {
		t.Fatalf("conflicts=%d, want 1", conflicts)
	}
	if !strings.Contains(got, "<<<<<<<") || !strings.Contains(got, "=======") || !strings.Contains(got, ">>>>>>>") {
		t.Fatalf("merged output missing conflict markers: %q", got)
	}
}
