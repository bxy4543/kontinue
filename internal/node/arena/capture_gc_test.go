package arena

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/storage"
	"lukechampine.com/blake3"
)

func captureFixture(t *testing.T) (budgetFixture, *Manager, string) {
	t.Helper()
	f := newBudgetFixture(t)
	l2 := filepath.Join(f.root, "cas")
	m, err := NewManager(ManagerConfig{L2CASDir: l2, ViewsDir: filepath.Join(f.root, "views"), RemoteStore: f.remote})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Shutdown)
	return f, m, filepath.Join(l2, storage.ChunkKey(f.hash))
}

func TestCapturedReplicaNeedsDurableRemoteAndIdleArena(t *testing.T) {
	for _, fault := range []string{"verified", "short-remote", "corrupt-remote", "corrupt-local", "offline", "missing-on-confirm", "claim", "raw", "view", "changed", "alias", "hardlink", "overlap", "cancel"} {
		t.Run(fault, func(t *testing.T) {
			f, m, file := captureFixture(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			switch fault {
			case "short-remote":
				f.publish(t, []byte("bad"))
			case "corrupt-remote":
				f.publish(t, make([]byte, len(f.data)))
			default:
				f.publish(t, f.data)
			}
			if fault == "corrupt-local" {
				if err := os.WriteFile(file, []byte("corrupt"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			check := func() error {
				switch fault {
				case "claim":
					return writeAtomicFile(filepath.Join(f.root, "cas/scratch/ownership/slot.json"), []byte("unknown"))
				case "raw":
					return writeAtomicFile(filepath.Join(f.root, "cas/scratch/raw-captures/work/in"), f.data)
				case "view":
					return os.Mkdir(filepath.Join(f.root, "views/active"), 0700)
				case "hardlink":
					return os.Link(file, filepath.Join(f.root, "protected"))
				case "changed":
					return writeAtomicFile(file, f.data)
				case "missing-on-confirm":
					return storage.ErrObjectNotFound
				case "offline":
					return errors.New("unavailable")
				case "cancel":
					cancel()
				case "overlap":
					m.captureGC.protect()()
				}
				return nil
			}
			m.cfg.RemoteStore = budgetRemote{Backend: f.remote, beforeConfirm: check}
			if fault == "alias" {
				local, err := storage.NewLocalFSBackend(m.cfg.L2CASDir)
				if err != nil {
					t.Fatal(err)
				}
				m.cfg.RemoteStore = local
			}
			before := f.inspect(t)
			if before.CaptureCandidates.Inodes != 1 || len(before.CaptureSample) != 1 {
				t.Fatal("missing dry run")
			}
			n, err := m.ReclaimCaptured(ctx, f.limits, f.root)
			if (err != nil) != (fault == "offline" || fault == "missing-on-confirm" || fault == "cancel") {
				t.Fatalf("unexpected error: %v", err)
			}
			_, statErr := os.Stat(file)
			if fault == "verified" {
				if n != 1 || !errors.Is(statErr, os.ErrNotExist) {
					t.Fatal(n, statErr)
				}
				if err := os.Remove(f.page); err != nil {
					t.Fatal(err)
				}
				ch := protocol.ChunkRef{Blake3Hash: f.hash, Length: int32(len(f.data))}
				reader, err := storage.OpenBlob(ctx, f.remote, storage.ChunkKey(f.hash))
				if err != nil {
					t.Fatal(err)
				}
				defer reader.Close()
				if _, err := readVerifiedChunk(reader, ch); err != nil {
					t.Fatal(err)
				}
			} else if n != 0 || statErr != nil {
				t.Fatal("removed protected capture", n, statErr)
			}
			if m.CaptureReview() != nil {
				t.Fatal("only remote absence may propose review")
			}
			after := f.inspect(t)
			for _, group := range []string{"snapshots", "releaseRecords"} {
				if before.Groups[group] != after.Groups[group] {
					t.Fatalf("changed %s", group)
				}
			}
		})
	}
}

func TestCapturedOrphanRequiresCurrentReview(t *testing.T) {
	for _, fault := range []string{"approved", "still-live", "restart", "stale", "replaced", "new-capture", "new-claim", "expired", "expired-after-approval", "corrupt-after-approval", "unavailable", "unknown-hash"} {
		t.Run(fault, func(t *testing.T) {
			f, m, path := captureFixture(t)
			sweep := func() int {
				t.Helper()
				n, err := m.ReclaimCaptured(t.Context(), f.limits, f.root)
				if err != nil {
					t.Fatal(err)
				}
				return n
			}
			if sweep() != 0 {
				t.Fatal("missing remote object evicted a local capture")
			}
			if sweep() != 0 {
				t.Fatal("pending review evicted a local capture")
			}
			r := m.CaptureReview()
			if !r.Valid() || len(r.Hashes) != 1 || r.Hashes[0] != f.hash {
				t.Fatal("incorrect proposal")
			}
			accept := true
			switch fault {
			case "still-live":
				r.Hashes = nil
			case "restart":
				m = &Manager{cfg: m.cfg}
				accept = false
			case "expired":
				m.captureGC.pending.deadline = time.Now().Add(-time.Second)
				accept = false
			case "stale":
				r.ID = strings.Repeat("0", 64)
				accept = false
			case "unknown-hash":
				r.Hashes = []string{strings.Repeat("0", 64)}
				accept = false
			}
			if m.AcceptCaptureReview(r) != accept || m.AcceptCaptureReview(r) {
				t.Fatal("wrong approval or duplicate replay")
			}
			switch fault {
			case "new-capture":
				m.captureGC.protect()()
			case "new-claim":
				if err := writeAtomicFile(filepath.Join(f.root, "cas/scratch/ownership/new.json"), f.data); err != nil {
					t.Fatal(err)
				}
			case "replaced":
				if err := writeAtomicFile(path, f.data); err != nil {
					t.Fatal(err)
				}
			case "expired-after-approval":
				m.captureGC.pending.deadline = time.Now().Add(-time.Second)
			case "corrupt-after-approval":
				f.publish(t, make([]byte, len(f.data)))
			case "unavailable":
				m.cfg.RemoteStore = nil
			}
			n := sweep()
			_, err := os.Stat(path)
			if fault == "approved" {
				if n != 1 || !errors.Is(err, os.ErrNotExist) {
					t.Fatal(n, err)
				}
			} else if n != 0 || err != nil {
				t.Fatal("lost capture without valid authorization", n, err)
			}
		})
	}
}

func TestCapturedEmptyShardRecovery(t *testing.T) {
	f, m, file := captureFixture(t)
	root := filepath.Dir(filepath.Dir(file))
	prefix := filepath.Base(filepath.Dir(file))
	if err := os.Remove(file); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"invalid", "abcd", "FADE", "ff"} {
		if name == prefix {
			continue
		}
		if err := os.Mkdir(filepath.Join(root, name), 0700); err != nil {
			t.Fatal(err)
		}
	}
	other := "abcd"
	if prefix == other {
		other = "beef"
	}
	if err := writeAtomicFile(filepath.Join(root, other, "unknown"), f.data); err != nil {
		t.Fatal(err)
	}
	before := f.inspect(t)
	if before.EmptyCaptureShards != 1 || before.CaptureCandidates.Inodes != 0 {
		t.Fatal("unexpected empty shard inventory", before)
	}
	// Even after the scan, rmdir cannot discard a new writer's contents.
	if err := os.WriteFile(file, f.data, 0600); err != nil {
		t.Fatal(err)
	}
	if n, err := removeEmptyShards(t.Context(), root, before, f.limits); err != nil || n != 0 {
		t.Fatal(n, err)
	}
	if err := os.Remove(file); err != nil {
		t.Fatal(err)
	}
	if n, err := m.ReclaimCaptured(t.Context(), f.limits, f.root); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	if _, err := os.Stat(filepath.Dir(file)); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("canonical directory remains", err)
	}
	if after := f.inspect(t); after.Total.Inodes+1 != before.Total.Inodes || after.EmptyCaptureShards != 0 {
		t.Fatal("unexpected removal")
	}
}

func TestCapturedReviewProgressPastLivePages(t *testing.T) {
	f, m, _ := captureFixture(t)
	for i := range budgetPageBatch {
		data := []byte{byte(i)}
		hash := fmt.Sprintf("%x", blake3.Sum256(data))
		if err := writeAtomicFile(filepath.Join(m.cfg.L2CASDir, storage.ChunkKey(hash)), data); err != nil {
			t.Fatal(err)
		}
	}
	for i, want := range []int{budgetPageBatch, 1} {
		if n, err := m.ReclaimCaptured(t.Context(), f.limits, f.root); err != nil || n != 0 {
			t.Fatal(n, err)
		}
		r := m.CaptureReview()
		if !r.Valid() || len(r.Hashes) != want {
			t.Fatalf("batch %d: %v", i, r)
		}
		if i == 0 {
			r.Hashes = nil
		}
		if !m.AcceptCaptureReview(r) {
			t.Fatal("rejected review")
		}
		if n, err := m.ReclaimCaptured(t.Context(), f.limits, f.root); err != nil || n != i {
			t.Fatal("lost progress", n, err)
		}
	}
	if got := f.inspect(t).CaptureCandidates.Inodes; got != budgetPageBatch {
		t.Fatal("removed a referenced page", got)
	}
}
