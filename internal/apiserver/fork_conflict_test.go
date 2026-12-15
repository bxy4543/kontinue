package apiserver

import (
	"context"
	"errors"
	"testing"

	"github.com/kontinue-sh/kontinue/internal/storetest"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

func TestForkNameConflictReleasesOnlyItsOwnCapture(t *testing.T) {
	withMetadataStores(t, func(t *testing.T, meta store.MetadataStore) {
		ctx := context.Background()
		srv := NewServer(ServerConfig{Meta: meta, Catalog: store.NewMemoryRuntimeCatalog()})
		defer srv.Close()
		for _, state := range []store.SandboxState{store.SandboxStateRunning, store.SandboxStateSuspended} {
			t.Run(string(state), func(t *testing.T) {
				id := "conflict-" + randHex(8)
				free, taken := id+"-a", id+"-z"
				owner := &store.SandboxRecord{
					SandboxID:      id,
					TenantID:       id,
					State:          state,
					ExecutionID:    1,
					CurrentSlotID:  "slot",
					LifecycleID:    id,
					BootstrapToken: "parent",
				}
				if err := meta.CreateSandbox(ctx, owner); err != nil {
					t.Fatal(err)
				}
				defer meta.DeleteSandbox(ctx, id)
				other := &store.SandboxRecord{SandboxID: taken, TenantID: id + "-other", State: store.SandboxStateRunning}
				if err := meta.CreateSandbox(ctx, other); err != nil {
					t.Fatal(err)
				}
				defer meta.DeleteSandbox(ctx, taken)
				snap := &store.SnapshotRecord{
					CarrierTier:       "default",
					SourceExecutionID: 1,
					ManifestDigest:    storetest.ManifestDigest,
					SnapshotID:        id + "-capture",
					SourceSandboxID:   id,
					TenantID:          id,
					Kind:              protocol.SnapshotKindLiveFork,
					BootstrapToken:    owner.BootstrapToken,
				}
				capture := store.SnapshotCapture{
					SnapshotID:  snap.SnapshotID,
					TenantID:    id,
					SourceID:    id,
					ExecutionID: owner.ExecutionID,
					Kind:        snap.Kind,
					LifecycleID: owner.LifecycleID,
					SlotID:      owner.CurrentSlotID,
				}
				publish := func() {
					t.Helper()
					if _, err := meta.ClaimSnapshot(ctx, capture); err != nil {
						t.Fatal(err)
					}
					if err := meta.PublishSnapshot(ctx, capture, snap, nil); err != nil {
						t.Fatal(err)
					}
				}
				defer meta.DeleteSnapshot(ctx, snap.SnapshotID)
				if state == store.SandboxStateSuspended {
					// A suspended fork reuses the parent's completed suspend capture.
					snap.Kind = protocol.SnapshotKindSessionSuspend
					capture.Kind = snap.Kind
					owner.State = store.SandboxStateSuspending
					owner.PendingSnapshotID = snap.SnapshotID
					if err := meta.SaveSandbox(ctx, owner); err != nil {
						t.Fatal(err)
					}
					publish()
					owner.PendingSnapshotID = ""
					owner.State = state
					owner.ActiveSnapshotID = snap.SnapshotID
					if err := meta.SaveSandbox(ctx, owner); err != nil {
						t.Fatal(err)
					}
				}
				req := ForkSandboxRequest{
					Count:    2,
					Children: []store.ForkChildConfig{{SandboxID: free}, {SandboxID: taken}},
				}
				if _, err := srv.prepareFork(ctx, id, &req, ""); !errors.Is(err, store.ErrSandboxExists) {
					t.Fatalf("occupied name was accepted: %v", err)
				}
				check, err := meta.GetSandbox(ctx, id)
				if err != nil || check.PendingFork != nil {
					t.Fatal("preflight left an active operation", err)
				}

				// Simulate the winner committing after preflight and before the child transaction.
				owner.PendingFork = &store.PendingFork{
					ForkReceipt: store.ForkReceipt{OperationID: id, ChildIDs: []string{free, taken}},
					SnapshotID:  snap.SnapshotID,
				}
				if err := meta.SaveSandbox(ctx, owner); err != nil {
					t.Fatal(err)
				}
				if state == store.SandboxStateRunning {
					publish()
				}
				if err := meta.CancelConflictingFork(ctx, id, "stale"); !errors.Is(err, store.ErrStaleExecutionFence) {
					t.Fatal("stale cancellation accepted")
				}
				if _, err := srv.prepareFork(ctx, id, nil, id); !errors.Is(err, store.ErrSandboxExists) {
					t.Fatalf("conflicting commit: %v", err)
				}
				check, err = meta.GetSandbox(ctx, id)
				if err != nil || check.PendingFork != nil || check.State != state || check.ActiveSnapshotID != owner.ActiveSnapshotID {
					t.Fatal("incorrect source after cancellation", err)
				}
				if _, err := meta.GetSandbox(ctx, free); !errors.Is(err, store.ErrNotFound) {
					t.Fatal("partial child committed")
				}
				current, err := meta.GetSandbox(ctx, taken)
				if err != nil || current.TenantID != other.TenantID {
					t.Fatal("changed the conflicting sandbox", err)
				}
				snapshot, err := meta.GetSnapshot(ctx, snap.SnapshotID)
				if err != nil || snapshot.Superseded != (state == store.SandboxStateRunning) {
					t.Fatal("incorrect capture retirement", err)
				}
			})
		}
	})
}
