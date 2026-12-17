package arena

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/telemetry"
	"go.opentelemetry.io/otel/attribute"
)

// CanRestoreLocally checks whether this node can prepare the requested memory
// view while its independent pager is unavailable. Reserving a Carrier and
// starting a runtime are separate operations. Preparation rechecks the files.
func (m *Manager) CanRestoreLocally(ctx context.Context, snapshotID string) (bool, error) {
	mf, err := m.ResolveManifest(ctx, snapshotID)
	if err != nil {
		return false, err
	}
	if m.cfg.L1TmpfsDir != "" {
		pin, err := pinPath(m.cfg.L1TmpfsDir, mf)
		if err != nil {
			return false, err
		}
		if _, err := m.verifyPin(ctx, pin, pin, mf); err == nil {
			return true, nil
		}
	}
	return m.hasLocalPages(ctx, mf)
}

func (m *Manager) hasLocalPages(ctx context.Context, mf *protocol.SnapshotManifest) (bool, error) {
	for _, ch := range mf.Chunks {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if ch.ZeroChunk {
			continue
		}
		present := false
		if m.cfg.L2CASDir != "" {
			for _, path := range localChunkPaths(m.cfg.L2CASDir, ch.Blake3Hash) {
				if info, err := os.Stat(path); err == nil && info.Mode().IsRegular() && info.Size() == int64(ch.Length) {
					present = true
					break
				}
			}
		}
		if !present {
			return false, nil
		}
	}
	return true, nil
}

// PrepareRestoreView selects the fastest Arena Tier available for restoring a resolved manifest:
// 1. L1_TMPFS: zero-copy hardlink view into host RAM tmpfs;
// 2. L2_NVME: local CAS materialization when all chunks exist on local NVMe;
// 3. L3_ARENAFS: instant FUSE mount backed by LazyPageReader (P2P + S3 Range + Hot-Page Prefetcher).
func (m *Manager) PrepareRestoreView(ctx context.Context, mf *protocol.SnapshotManifest, viewID string) (viewPath string, tier string, copiedBytes int64, err error) {
	return m.prepareRestoreView(ctx, mf, viewID, false)
}

func (m *Manager) prepareRestoreView(ctx context.Context, mf *protocol.SnapshotManifest, viewID string, pinnedOnly bool) (viewPath string, tier string, copiedBytes int64, err error) {
	defer m.captureGC.protect()()
	if mf == nil || !protocol.ValidSnapshotID(mf.SnapshotID) {
		return "", "", 0, errors.New("invalid restore manifest")
	}
	if err := mf.ValidatePageMap(); err != nil {
		return "", "", 0, err
	}
	snapshotID := mf.SnapshotID
	ctx, span := telemetry.StartSpan(ctx, "kontinue-arena", "arena.prepare_restore_view",
		attribute.String(telemetry.AttrSnapshotID, snapshotID),
		attribute.String("view.id", viewID),
	)
	defer func() {
		if tier != "" {
			span.SetAttributes(attribute.String(telemetry.AttrArenaTier, tier), attribute.Int64("restore.view_copied_bytes", copiedBytes))
		}
		telemetry.EndSpan(span, err)
	}()
	var createdViewPath string
	var retainedView bool
	defer func() {
		if err != nil && createdViewPath != "" && !retainedView {
			_ = m.ReleaseView(createdViewPath)
			_ = os.RemoveAll(createdViewPath)
		}
	}()

	if !filepath.IsLocal(viewID) || filepath.Base(viewID) != viewID || viewID == "." {
		return "", "", 0, fmt.Errorf("invalid view ID %q", viewID)
	}
	if m.cfg.L1TmpfsDir != "" {
		path, err := m.linkPin(ctx, mf, viewID)
		if err != nil {
			return "", "", 0, err
		}
		if path != "" {
			return path, TierL1Tmpfs, 0, nil
		}
	}
	if pinnedOnly {
		return "", "", 0, nil
	}
	viewDir := filepath.Join(m.cfg.ViewsDir, viewID)
	if err = writeWithPageReclaim(ctx, m.cfg.L2CASDir, viewDir, 0, func() error {
		return os.Mkdir(viewDir, 0700)
	}); err != nil {
		return "", "", 0, err
	}
	createdViewPath = viewDir

	allLocal, err := m.hasLocalPages(ctx, mf)
	if err != nil {
		return "", "", 0, err
	}

	req := pageRequest{Manifest: mf, Peer: m.originPeer(ctx, mf)}
	if !allLocal {
		req.HotPageIndices = m.loadPageHints(ctx, mf)
	}
	if !allLocal && m.pages != nil {
		// The page server serializes mount and release, including a prepare
		// whose caller disappeared. Its request record fences late RPCs.
		identity, err := m.registerPageRequest(ctx, viewID, viewDir, snapshotID)
		if err != nil {
			return "", "", 0, err
		}
		retainedView = true
		req.Mountpoint = identity
		result, err := m.pages.prepare(ctx, viewID, req)
		if err != nil {
			return "", "", 0, fmt.Errorf("%w: %v", ErrPageServerUnavailable, err)
		}
		h := &servedView{client: m.pages, id: viewID, identity: result.Identity}
		m.trackView(viewDir, h)
		return viewDir, TierL3ArenaFS, result.Copied, nil
	}

	tier, copiedBytes, err = m.preparePages(ctx, viewDir, req, allLocal, false)
	if err != nil {
		return "", "", 0, err
	}
	retainedView = true
	return viewDir, tier, copiedBytes, nil
}

func (m *Manager) preparePages(ctx context.Context, viewDir string, req pageRequest, allLocal, requireFUSE bool) (string, int64, error) {
	stagingPages := filepath.Join(m.cfg.L2CASDir, "staging", filepath.Base(viewDir), "backing.pages")
	reader, rErr := NewLazyPageReader(ctx, LazyReaderOptions{
		Manifest:       req.Manifest,
		HotPageIndices: req.HotPageIndices,
		LocalCASDir:    m.cfg.L2CASDir,
		BackingFile:    stagingPages,
		RemoteStore:    m.cfg.RemoteStore,
		OriginPeerAddr: req.Peer,
		NodeRPC:        m.cfg.NodeRPC,
		TraceAccess:    true,
	})
	if rErr != nil {
		return "", 0, rErr
	}

	if allLocal {
		copied, err := m.materializeCoreArtifacts(ctx, viewDir, req.Manifest)
		if err == nil {
			reader.copiedBytes.Add(copied)
			err = writeWithPageReclaim(ctx, m.cfg.L2CASDir, viewDir, 0, func() error {
				return materializePages(ctx, viewDir, reader)
			})
		}
		if err != nil {
			_ = reader.Close()
			return "", 0, err
		}
		_ = reader.Close()
		m.trackView(viewDir, &plainDirHandle{dir: viewDir})
		return TierL2NVMe, reader.copiedBytes.Load(), nil
	}

	// Tier 3: Cross-node / cold-cache L3 ArenaFS FUSE lazy mount + Hot-Page Prefetcher.
	core, err := m.openMountedCore(ctx, req.Manifest, filepath.Dir(stagingPages))
	if err != nil {
		_ = reader.Close()
		return "", 0, err
	}
	closer, mErr := mountArenaFSView(ctx, viewDir, core, reader, requireFUSE)
	if mErr != nil {
		core.close()
		_ = reader.Close()
		return "", 0, mErr
	}
	m.trackView(viewDir, closer)
	if _, plain := closer.(*plainDirHandle); plain {
		core.close()
		return TierL3Materialized, reader.copiedBytes.Load(), nil
	}
	return TierL3ArenaFS, reader.copiedBytes.Load(), nil
}

type faultSource interface {
	pageHints() *pageHints
}

func (m *Manager) ReleaseView(path string) error {
	hints, err := m.unmountView(path)
	if err == nil {
		m.savePageHints(hints)
	}
	return err
}

func (m *Manager) unmountView(path string) (*pageHints, error) {
	result, err, _ := m.releases.Do(path, func() (any, error) {
		m.mu.RLock()
		closer := m.activeViews[path]
		m.mu.RUnlock()
		if closer == nil {
			return nil, nil
		}
		if err := closer.Close(); err != nil {
			return nil, err
		}
		m.mu.Lock()
		delete(m.activeViews, path)
		m.mu.Unlock()
		if src, ok := closer.(faultSource); ok {
			return src.pageHints(), nil
		}
		return nil, nil
	})
	hints, _ := result.(*pageHints)
	return hints, err
}

func (m *Manager) trackView(path string, closer ViewCloser) {
	m.mu.Lock()
	m.activeViews[path] = closer
	m.mu.Unlock()
}

func cloneDirHardlinks(srcDir, dstDir string) error {
	for _, name := range []string{protocol.GVisorCheckpointImg, protocol.GVisorPagesMetaImg, protocol.GVisorPagesImg} {
		if err := os.Link(filepath.Join(srcDir, name), filepath.Join(dstDir, name)); err != nil {
			return err
		}
	}
	return nil
}
