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

// PublishSnapshot creates an independent capture. Persistent captures need a
// running source until publication commits, even when the test only reads snapshots.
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
	if c.Kind == protocol.SnapshotKindPersistent {
		source := &store.SandboxRecord{
			SandboxID:     c.SourceID,
			TenantID:      c.TenantID,
			ExecutionID:   c.ExecutionID,
			LifecycleID:   c.LifecycleID,
			CurrentSlotID: c.SlotID,
			State:         store.SandboxStateRunning,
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
