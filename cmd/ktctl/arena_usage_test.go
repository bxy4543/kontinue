package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kontinue-sh/kontinue/internal/node/arena"
)

func testArena(t *testing.T) (string, string) {
	t.Helper()
	root := t.TempDir()
	hash := strings.Repeat("a", 64)
	page := "cas/page-cache/aa/" + hash + ".bin"
	for _, name := range []string{page, "cas/page-cache/00/" + hash + ".bin", "cas/page-cache/aa/.chunk-tmp", "cas/cas/chunks/aaaa/" + hash + ".bin", "cas/snapshots/id/manifest.json", "cas/scratch/ownership/one.receipt", "cas/scratch/ownership/two.retired"} {
		file := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(file), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, []byte("private fixture"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Mkdir(filepath.Join(root, "views"), 0700); err != nil {
		t.Fatal(err)
	}
	return root, page
}

func TestArenaUsageReadOnlyBudget(t *testing.T) {
	root, page := testArena(t)
	var out bytes.Buffer
	err := runArenaUsage(t.Context(), []string{"--root", root, "--max-inodes", "1", "--sample", "10"}, &out)
	if err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("wanted budget failure, got %v", err)
	}
	var report arena.Usage
	if err := json.Unmarshal(out.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	if report.Busy || !report.OverBudget || report.CacheCandidates.Inodes != 1 || len(report.Sample) != 1 || report.Sample[0] != page {
		t.Fatalf("unsafe candidate set: %+v", report)
	}
	if report.CaptureCandidates.Inodes != 1 || len(report.CaptureSample) != 1 || report.CaptureSample[0] != "cas/cas/chunks/aaaa/"+strings.Repeat("a", 64)+".bin" {
		t.Fatalf("unsafe capture candidates: %+v", report)
	}
	if bytes.Contains(out.Bytes(), []byte("private fixture")) {
		t.Fatal("inventory disclosed file contents")
	}
	if report.Groups["releaseRecords"].Inodes != 2 || report.Groups["capturedChunks"].Logical != 15 || report.Groups["snapshots"].Logical != 15 {
		t.Fatalf("unexpected classification: %+v", report.Groups)
	}
	var total arena.Size
	for _, group := range report.Groups {
		total.Inodes += group.Inodes
		total.Logical += group.Logical
		total.Allocated += group.Allocated
	}
	if total != report.Total {
		t.Fatalf("total mismatch: %+v, %+v", total, report.Total)
	}
	data, err := os.ReadFile(filepath.Join(root, page))
	if err != nil || string(data) != "private fixture" {
		t.Fatal("cache entry changed")
	}
	out.Reset()
	if err := runArenaUsage(t.Context(), []string{"--root", root}, &out); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out.String(), page) || strings.Contains(out.String(), "cas/cas/chunks/") {
		t.Fatal("candidate paths require an explicit sample limit")
	}
}

func TestArenaUsageProtectsClaimsViewsAndCaptures(t *testing.T) {
	for _, name := range []string{"cas/scratch/ownership/staged.json", "cas/scratch/ownership/.pending-1", "views/runtime", "cas/scratch/raw-captures/preparing"} {
		t.Run(name, func(t *testing.T) {
			root, _ := testArena(t)
			if err := os.MkdirAll(filepath.Join(root, name), 0700); err != nil {
				t.Fatal(err)
			}
			report, err := arena.InspectUsage(t.Context(), root, 10)
			if err != nil {
				t.Fatal(err)
			}
			if !report.Busy || report.CacheCandidates.Inodes != 0 || len(report.Sample) != 0 || report.CaptureCandidates.Inodes != 0 || len(report.CaptureSample) != 0 {
				t.Fatalf("busy node supplied candidates: %+v", report)
			}
		})
	}
}

func TestArenaUsageDoesNotFollowLinksOrDoubleCountInodes(t *testing.T) {
	root, page := testArena(t)
	if err := os.Link(filepath.Join(root, page), filepath.Join(root, "shared")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(t.TempDir(), filepath.Join(root, "external")); err != nil {
		t.Fatal(err)
	}
	report, err := arena.InspectUsage(t.Context(), root, 10)
	if err != nil {
		t.Fatal(err)
	}
	if report.SharedLinks != 1 || report.CacheCandidates.Inodes != 0 || report.Total.Logical != 7*15 {
		t.Fatalf("incorrect link accounting: %+v", report)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := arena.InspectUsage(ctx, root, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled scan: %v", err)
	}
	if _, err := arena.InspectUsage(t.Context(), t.TempDir(), 1); err == nil {
		t.Fatal("missing arena accepted")
	}
}
