package arena

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/storage"
	"golang.org/x/sys/unix"
)

// The worker owns captured chunks even when Redis and the API are unavailable.
// Only the final local recheck/unlink holds mu. Never block publication on
// object storage, the global snapshot mark or a full inventory walk.
type captureCollector struct {
	mu         sync.Mutex
	active     int
	generation uint64
	pending    *captureProposal
	after      string
}

type captureProposal struct {
	id       string
	deadline time.Time
	files    map[string]fs.FileInfo
	allowed  map[string]bool // nil until the API has completed its mark
}

// A later capture can reuse an existing inode without changing its timestamps.
// Invalidate a pending mark on entry, even if the operation subsequently fails.
func (g *captureCollector) protect() func() {
	g.mu.Lock()
	g.generation++
	g.active++
	g.pending = nil
	g.mu.Unlock()
	return func() {
		g.mu.Lock()
		g.active--
		g.mu.Unlock()
	}
}

// CaptureReview only advertises locally verified chunks missing from storage.
func (m *Manager) CaptureReview() *protocol.CaptureReview {
	g := &m.captureGC
	g.mu.Lock()
	defer g.mu.Unlock()
	p := g.pending
	if p == nil || p.allowed != nil || !time.Now().Before(p.deadline) {
		return nil
	}
	r := &protocol.CaptureReview{ID: p.id}
	for hash := range p.files {
		r.Hashes = append(r.Hashes, hash)
	}
	return r
}

// AcceptCaptureReview never performs filesystem operations. Even an authenticated
// API caller can only approve a subset of the worker's outstanding proposal.
func (m *Manager) AcceptCaptureReview(r *protocol.CaptureReview) bool {
	if !r.Valid() {
		return false
	}
	g := &m.captureGC
	g.mu.Lock()
	defer g.mu.Unlock()
	p := g.pending
	if p == nil || p.id != r.ID || p.allowed != nil || !time.Now().Before(p.deadline) {
		return false
	}
	allowed := make(map[string]bool, len(r.Hashes))
	for _, hash := range r.Hashes {
		if p.files[hash] == nil {
			return false
		}
		allowed[hash] = true
	}
	p.allowed = allowed
	return true
}

func samePage(a, b fs.FileInfo) bool {
	return a != nil && b != nil && os.SameFile(a, b) && a.Size() == b.Size() && a.ModTime().Equal(b.ModTime())
}

// An empty shard still consumes an inode. Use rmdir only on a canonical
// directory observed in this scan, even if a prior sweep crashed after unlink.
func removeEmptyShards(ctx context.Context, root string, usage *Usage, b Budget) (int, error) {
	dir, err := os.OpenFile(root, os.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW, 0)
	if err != nil {
		return 0, err
	}
	defer dir.Close()
	count := 0
	for _, info := range usage.emptyShards {
		if err := ctx.Err(); err != nil {
			return count, err
		}
		var stat unix.Stat_t
		if err := unix.Fstatat(int(dir.Fd()), info.Name(), &stat, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return count, err
		}
		was := info.Sys().(*syscall.Stat_t)
		if stat.Mode&unix.S_IFMT != unix.S_IFDIR || stat.Dev != was.Dev || stat.Ino != was.Ino {
			continue
		}
		err := unix.Unlinkat(int(dir.Fd()), info.Name(), unix.AT_REMOVEDIR)
		if errors.Is(err, unix.ENOTEMPTY) || errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return count, err
		}
		count++
		usage.Total.subtractEntry(info)
		if !b.Exceeded(usage.Total) {
			break
		}
	}
	return count, nil
}

// ReclaimCaptured checks one bounded batch per sampling interval. A verified
// remote replica can supply future restores. A 404 alone can never authorize
// unlinking a local page. The global mark must also exclude that hash.
func (m *Manager) ReclaimCaptured(ctx context.Context, b Budget, root string) (int, error) {
	if !b.Enabled() || m.cfg.RemoteStore == nil {
		return 0, nil
	}
	if err := b.ValidateLayout(root, m.cfg.L2CASDir, m.cfg.ViewsDir); err != nil {
		return 0, err
	}
	g := &m.captureGC
	g.mu.Lock()
	if g.active != 0 {
		g.mu.Unlock()
		return 0, nil
	}
	pending := g.pending
	if pending != nil && !time.Now().Before(pending.deadline) {
		g.pending, pending = nil, nil
	}
	if pending != nil && pending.allowed == nil {
		g.mu.Unlock()
		return 0, nil
	}
	generation, after := g.generation, g.after
	g.mu.Unlock()

	before, err := b.inspect(ctx, root, "", after)
	if err != nil || !before.OverBudget {
		return 0, err
	}
	chunks := filepath.Join(m.cfg.L2CASDir, "cas", "chunks")
	if len(before.emptyShards) > 0 {
		// Empty directories need no remote I/O. Clear them before spending
		// bandwidth or evicting pages that might still serve local restores.
		g.mu.Lock()
		defer g.mu.Unlock()
		if g.active != 0 || generation != g.generation {
			return 0, nil
		}
		return removeEmptyShards(ctx, chunks, before, b)
	}
	if pending != nil {
		g.mu.Lock()
		if g.pending != pending {
			g.mu.Unlock()
			return 0, nil
		}
		g.pending = nil
		g.mu.Unlock()
	}
	checked := make(map[string]fs.FileInfo)
	missing := make(map[string]fs.FileInfo)
	remaining := before.Total
	for _, info := range before.captured {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		hash := strings.TrimSuffix(info.Name(), ".bin")
		key := storage.ChunkKey(hash)
		// A local fallback may alias this worker's L2 directory.
		if local, ok := m.cfg.RemoteStore.(*storage.LocalFSBackend); ok {
			remote, err := os.Stat(filepath.Join(local.Root(), key))
			if err == nil && os.SameFile(info, remote) {
				continue
			}
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				return 0, err
			}
		}
		file := filepath.Join(m.cfg.L2CASDir, key)
		if _, err := readPeerPage(file, hash); err != nil {
			if errors.Is(err, storage.ErrBlobIntegrity) || errors.Is(err, os.ErrNotExist) {
				continue
			}
			return 0, err
		}
		err := verifyRemotePage(ctx, m.cfg.RemoteStore, hash, info.Size())
		switch {
		case errors.Is(err, storage.ErrObjectNotFound):
			if pending == nil || !samePage(pending.files[hash], info) {
				missing[hash] = info
				continue
			}
			if !pending.allowed[hash] || !time.Now().Before(pending.deadline) {
				continue
			}
		case errors.Is(err, storage.ErrBlobIntegrity):
			continue
		case err != nil:
			return 0, err
		}
		checked[info.Name()] = info
		remaining.subtractEntry(info)
		if !b.Exceeded(remaining) {
			break
		}
	}

	// A second walk excludes new durable claims, raw capture directories
	// (including orphaned Rust helpers), active views and new hard links.
	current, err := b.inspect(ctx, root, "", after)
	if err != nil || !current.OverBudget || current.Busy || current.SkippedMounts != 0 {
		return 0, err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.active != 0 || generation != g.generation || (pending != nil && pending.allowed != nil && !time.Now().Before(pending.deadline)) {
		return 0, nil
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	g.after = ""
	if len(before.captured) == budgetPageBatch {
		g.after = before.CaptureSample[len(before.captured)-1]
	}
	if len(missing) > 0 && b.Exceeded(remaining) {
		var id [32]byte
		rand.Read(id[:])
		g.pending = &captureProposal{id: hex.EncodeToString(id[:]), files: missing, deadline: time.Now().Add(time.Minute)}
		g.after = after // recheck these same inodes when the API responds
	}
	if len(checked) == 0 {
		return 0, nil
	}
	dir, err := os.OpenFile(chunks, os.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW, 0)
	if err != nil {
		return 0, err
	}
	defer dir.Close()
	count := 0
	for _, info := range current.captured {
		if !samePage(checked[info.Name()], info) {
			continue
		}
		if err := ctx.Err(); err != nil {
			return count, err
		}
		ok, err := unlinkPage(dir, info, 4)
		if err != nil {
			return count, err
		}
		if ok {
			count++
			current.Total.subtractEntry(info)
			if !b.Exceeded(current.Total) {
				break
			}
		}
	}
	return count, nil
}

func (s *Size) subtractEntry(info fs.FileInfo) {
	s.Allocated -= uint64(info.Sys().(*syscall.Stat_t).Blocks) * 512
	s.Inodes--
}
