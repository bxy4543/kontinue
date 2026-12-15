package apiserver

import (
	"context"
	"errors"
	"fmt"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/storage"
)

func (s *Server) collectSnapshots(ctx context.Context) error {
	if s.cfg.CAS == nil {
		return nil
	}
	candidates, err := s.cfg.Meta.ListGCandidateSnapshots(ctx)
	if err != nil || len(candidates) == 0 {
		return err
	}
	release, err := s.cfg.Meta.LockSnapshotSet(ctx, true)
	if err != nil {
		return err
	}
	defer release()
	if pending, err := s.cfg.Meta.UnpublishedSnapshot(ctx); err != nil {
		return err
	} else if pending != "" {
		return fmt.Errorf("snapshot %s awaits publication", pending)
	}
	// A publisher may have added references while the collector waited.
	candidates, err = s.cfg.Meta.ListGCandidateSnapshots(ctx)
	if err != nil || len(candidates) == 0 {
		return err
	}
	doomed := make(map[string]bool, len(candidates))
	for _, snap := range candidates {
		doomed[snap.SnapshotID] = true
	}
	remaining, err := s.cfg.Meta.ListAllSnapshots(ctx)
	if err != nil {
		return err
	}
	live := map[string]bool{}
	for _, snap := range remaining {
		if doomed[snap.SnapshotID] {
			continue
		}
		mf, err := s.gcManifest(ctx, snap)
		if err != nil {
			return err
		}
		for _, ch := range mf.Chunks {
			if !ch.ZeroChunk {
				live[ch.Blake3Hash] = true
			}
		}
	}
	for _, snap := range candidates {
		mf, err := s.gcManifest(ctx, snap)
		if err != nil && !errors.Is(err, storage.ErrObjectNotFound) {
			return err
		}
		if mf != nil {
			for _, ch := range mf.Chunks {
				if ch.ZeroChunk || live[ch.Blake3Hash] {
					continue
				}
				if err := s.cfg.CAS.DeleteBlob(ctx, storage.ChunkKey(ch.Blake3Hash)); err != nil {
					return err
				}
			}
		}
		// Deletions are idempotent. Keep the manifest and candidate row until
		// their dependent objects are gone so an interrupted sweep can retry.
		for _, name := range []string{protocol.GVisorCheckpointImg, protocol.GVisorPagesMetaImg, protocol.RootfsUpperTar, protocol.ManifestFileName} {
			if err := s.cfg.CAS.DeleteBlob(ctx, storage.ArtifactKey(snap.SnapshotID, name)); err != nil {
				return err
			}
		}
		if err := s.cfg.Meta.DeleteSnapshot(ctx, snap.SnapshotID); err != nil {
			return err
		}
	}
	if local, ok := s.cfg.CAS.(*storage.LocalFSBackend); ok {
		hashes, err := local.ListLocalChunkHashes()
		if err != nil {
			return err
		}
		for _, h := range hashes {
			if !live[h] {
				if err := local.DeleteBlob(ctx, storage.ChunkKey(h)); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (s *Server) gcManifest(ctx context.Context, snap store.SnapshotRecord) (*protocol.SnapshotManifest, error) {
	if !protocol.ValidSnapshotID(snap.SnapshotID) {
		return nil, fmt.Errorf("invalid snapshot ID in metadata")
	}
	mf, err := s.cfg.CAS.GetManifest(ctx, snap.SnapshotID)
	if err != nil {
		return nil, fmt.Errorf("read manifest %s: %w", snap.SnapshotID, err)
	}
	if err := snap.ValidateManifest(mf); err != nil {
		return nil, err
	}
	return mf, nil
}
