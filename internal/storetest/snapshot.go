// Package storetest builds fixtures using the same transactions as the control plane.
package storetest

import (
	"context"
	"crypto/rand"
	"errors"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

// ManifestDigest is a syntactically valid digest for metadata-only fixtures.
const ManifestDigest = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

// PublishSnapshot keeps a matching source and intent until publication commits.
func PublishSnapshot(ctx context.Context, db store.MetadataStore, snap *store.SnapshotRecord) (err error) {
	if snap.SourceSandboxID == "" {
		snap.SourceSandboxID = "source-" + rand.Text()
	}
	c := store.SnapshotCapture{
		SnapshotID:  snap.SnapshotID,
		TenantID:    snap.TenantID,
		SourceID:    snap.SourceSandboxID,
		ExecutionID: snap.SourceExecutionID,
		Kind:        snap.Kind,
		LifecycleID: rand.Text(),
		SlotID:      rand.Text(),
	}
	if c.Kind == protocol.SnapshotKindPersistent || c.Kind == protocol.SnapshotKindSessionSuspend || c.Kind == protocol.SnapshotKindLiveFork {
		source := &store.SandboxRecord{
			SandboxID:     c.SourceID,
			TenantID:      c.TenantID,
			ExecutionID:   c.ExecutionID,
			LifecycleID:   c.LifecycleID,
			CurrentSlotID: c.SlotID,
			State:         store.SandboxStateRunning,
		}
		switch c.Kind {
		case protocol.SnapshotKindSessionSuspend:
			source.State = store.SandboxStateSuspending
			source.PendingSnapshotID = c.SnapshotID
		case protocol.SnapshotKindLiveFork:
			source.PendingFork = &store.PendingFork{SnapshotID: c.SnapshotID}
		}
		if err := db.CreateSandbox(ctx, source); err != nil {
			return err
		}
		defer func() { err = errors.Join(err, db.DeleteSandbox(ctx, c.SourceID)) }()
	}
	if _, err := db.ClaimSnapshot(ctx, c); err != nil {
		return err
	}
	return db.PublishSnapshot(ctx, c, snap, nil)
}
