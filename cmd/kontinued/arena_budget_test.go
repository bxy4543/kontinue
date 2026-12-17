package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/kontinue-sh/kontinue/internal/node/arena"
)

func TestBudgetSamplerFailsClosedAndRecovers(t *testing.T) {
	m := arenaMonitor{root: t.TempDir()}
	if m.pressure() {
		t.Fatal("disabled budget denied admission")
	}
	m.limits = arena.Budget{MaxInodes: 3}
	if !m.pressure() {
		t.Fatal("unsampled worker admitted work")
	}
	if _, _, err := m.sample(t.Context()); err == nil || !m.pressure() {
		t.Fatal("incomplete root admitted work")
	}
	for _, dir := range []string{"cas", "views"} {
		if err := os.Mkdir(filepath.Join(m.root, dir), 0700); err != nil {
			t.Fatal(err)
		}
	}
	check := func(blocked bool) {
		t.Helper()
		if _, _, err := m.sample(t.Context()); err != nil || m.pressure() != blocked {
			t.Fatalf("pressure=%v err=%v", m.pressure(), err)
		}
	}
	check(false)
	old := time.Now().Add(-time.Minute)
	m.admittedUntil.Store(&old)
	if !m.pressure() {
		t.Fatal("stale measurement admitted work")
	}
	p := filepath.Join(m.root, "unique")
	if err := os.WriteFile(p, []byte("protected"), 0600); err != nil {
		t.Fatal(err)
	}
	check(true)
	if err := os.Remove(p); err != nil {
		t.Fatal(err)
	}
	check(false)
	if err := os.Remove(filepath.Join(m.root, "views")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := m.sample(t.Context()); err == nil || !m.pressure() {
		t.Fatal("scan failure left admission open")
	}
}
