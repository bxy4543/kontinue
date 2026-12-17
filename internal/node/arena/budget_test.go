package arena

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/kontinue-sh/kontinue/pkg/storage"
	"lukechampine.com/blake3"
)

type budgetRemote struct {
	storage.Backend
	beforeConfirm func() error
}

func (b budgetRemote) ConfirmBlob(ctx context.Context, key string) error {
	if err := b.beforeConfirm(); err != nil {
		return err
	}
	return b.Backend.ConfirmBlob(ctx, key)
}

type budgetFixture struct {
	root       string
	remote     storage.Backend
	limits     Budget
	page, hash string
	data       []byte
}

func newBudgetFixture(t *testing.T) budgetFixture {
	t.Helper()
	root := t.TempDir()
	remote, err := storage.NewLocalFSBackend(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	data := bytes.Repeat([]byte("page"), 4096)
	hash := fmt.Sprintf("%x", blake3.Sum256(data))
	l2 := filepath.Join(root, "cas")
	page := cachedPagePath(l2, hash)
	if err := os.Mkdir(filepath.Join(root, "views"), 0700); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{page, filepath.Join(l2, storage.ChunkKey(hash)), filepath.Join(l2, "snapshots", "staged", "manifest.json"), filepath.Join(l2, "scratch", "ownership", "old.receipt"), filepath.Join(l2, "scratch", "ownership", "old.retired")} {
		if err := writeAtomicFile(name, data); err != nil {
			t.Fatal(err)
		}
	}
	report, err := InspectUsage(t.Context(), root, 1)
	if err != nil {
		t.Fatal(err)
	}
	if report.Busy || len(report.Sample) != 1 || report.CacheCandidates.Inodes != 1 {
		t.Fatalf("inventory %+v", report)
	}
	return budgetFixture{root: root, remote: remote, limits: Budget{MaxInodes: report.Total.Inodes - 1}, page: page, hash: hash, data: data}
}

func (f budgetFixture) publish(t *testing.T, data []byte) {
	t.Helper()
	if err := f.remote.PutBlob(t.Context(), storage.ChunkKey(f.hash), bytes.NewReader(data), int64(len(data))); err != nil {
		t.Fatal(err)
	}
}

func (f budgetFixture) inspect(t *testing.T) *Usage {
	t.Helper()
	r, err := f.limits.Inspect(t.Context(), f.root, "")
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestArenaBudgetReclaimsVerifiedDownloadOnly(t *testing.T) {
	f := newBudgetFixture(t)
	f.publish(t, f.data)
	before := f.inspect(t)
	if !before.OverBudget || (Budget{MaxBytes: before.Total.Allocated}).Exceeded(before.Total) || !(Budget{MaxBytes: before.Total.Allocated - 1}).Exceeded(before.Total) {
		t.Fatal("budget boundary")
	}
	n, err := f.limits.ReclaimDownloads(t.Context(), f.root, f.remote, before)
	if err != nil || n != 1 {
		t.Fatalf("removed %d: %v", n, err)
	}
	if _, err := os.Stat(f.page); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("download still present")
	}
	after := f.inspect(t)
	if after.OverBudget || after.Total.Inodes+1 != before.Total.Inodes {
		t.Fatal("unexpected files deleted")
	}
	for _, kind := range []string{"snapshots", "releaseRecords", "capturedChunks"} {
		if after.Groups[kind] != before.Groups[kind] || after.Groups[kind].Logical == 0 {
			t.Fatal(kind)
		}
	}
	// Replaying an interrupted pass cannot remove another object.
	if n, err := f.limits.ReclaimDownloads(t.Context(), f.root, f.remote, before); err != nil || n != 0 {
		t.Fatal(n, err)
	}
}

func TestArenaBudgetPreservesUnconfirmedOrActiveData(t *testing.T) {
	for _, fault := range []string{"missing", "corrupt", "unconfirmed", "cancel", "staged", "view", "capture", "replaced", "hardlink"} {
		t.Run(fault, func(t *testing.T) {
			f := newBudgetFixture(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if fault == "corrupt" {
				f.publish(t, bytes.Repeat([]byte("x"), len(f.data)))
			} else if fault != "missing" {
				f.publish(t, f.data)
			}
			r := f.inspect(t)
			backend := budgetRemote{Backend: f.remote, beforeConfirm: func() error {
				switch fault {
				case "unconfirmed":
					return errors.New("storage offline")
				case "cancel":
					cancel()
				case "staged":
					return writeAtomicFile(filepath.Join(f.root, "cas/scratch/ownership/staged.json"), f.data)
				case "view":
					return os.Mkdir(filepath.Join(f.root, "views/running"), 0700)
				case "capture":
					return writeAtomicFile(filepath.Join(f.root, "cas/scratch/raw-captures/pending"), f.data)
				case "replaced":
					return writeAtomicFile(f.page, f.data)
				case "hardlink":
					return os.Link(f.page, filepath.Join(f.root, "shared"))
				}
				return nil
			}}
			n, err := f.limits.ReclaimDownloads(ctx, f.root, backend, r)
			if n != 0 {
				t.Fatal("reclaimed protected data")
			}
			switch fault {
			case "missing", "corrupt", "unconfirmed", "cancel":
				if err == nil {
					t.Fatal("verification failure was ignored")
				}
			default:
				if err != nil {
					t.Fatal(err)
				}
			}
			if data, err := os.ReadFile(f.page); err != nil || !bytes.Equal(data, f.data) {
				t.Fatalf("lost page after %s: %v", fault, err)
			}
		})
	}
}

func TestArenaBudgetLayout(t *testing.T) {
	b := Budget{MaxBytes: 1}
	if b.ValidateLayout("/arena", "/other", "/arena/views") == nil || b.ValidateLayout("/arena", "/arena/cas", "/other") == nil {
		t.Fatal("unexpected custom budget layout")
	}
	if err := b.ValidateLayout("/arena", "/arena/cas", "/arena/views"); err != nil {
		t.Fatal(err)
	}
	if err := (Budget{}).ValidateLayout("/arena", "/other", "/views"); err != nil {
		t.Fatal(err)
	}
}

func TestArenaBudgetSkipsUnavailablePagesAndContinuesAfterRestart(t *testing.T) {
	f := newBudgetFixture(t)
	// One full verification batch has no remote copy. A verified page in
	// the next batch must remain reachable, including after a cursor reset.
	for i := 0; i < budgetPageBatch+1; i++ {
		data := []byte(fmt.Sprintf("page-%d", i))
		hash := fmt.Sprintf("%x", blake3.Sum256(data))
		name := cachedPagePath(filepath.Join(f.root, "cas"), hash)
		if err := writeAtomicFile(name, data); err != nil {
			t.Fatal(err)
		}
	}
	first := f.inspect(t)
	if len(first.Sample) != budgetPageBatch || first.NextPage() == "" {
		t.Fatal("missing cursor")
	}
	if n, err := f.limits.ReclaimDownloads(t.Context(), f.root, f.remote, first); n != 0 || !errors.Is(err, storage.ErrObjectNotFound) {
		t.Fatal(n, err)
	}
	later, err := f.limits.Inspect(t.Context(), f.root, first.NextPage())
	if err != nil || len(later.Sample) != 2 || later.NextPage() != "" {
		t.Fatalf("incomplete second batch: %v", err)
	}
	good := filepath.Join(f.root, later.Sample[1])
	data, err := os.ReadFile(good)
	if err != nil {
		t.Fatal(err)
	}
	f.hash = fmt.Sprintf("%x", blake3.Sum256(data))
	f.publish(t, data)
	if n, err := f.limits.ReclaimDownloads(t.Context(), f.root, f.remote, later); n != 1 || err != nil {
		t.Fatal(n, err)
	}
	if _, err := os.Stat(good); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("verified page was retained")
	}
	if after := f.inspect(t); after.CacheCandidates.Inodes != budgetPageBatch+1 || !after.OverBudget {
		t.Fatal("unconfirmed pages must survive reconciliation")
	}
}
