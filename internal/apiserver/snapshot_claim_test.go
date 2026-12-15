package apiserver

import (
	"context"
	"errors"
	"testing"

	"github.com/kontinue-sh/kontinue/internal/storetest"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

// Competing deployments share one immutable object namespace. Exercise both
// store implementations, including a publication interrupted after capture.
func TestSnapshotCaptureOwnershipAndReplay(t *testing.T) {
	withMetadataStores(t, func(t *testing.T, meta store.MetadataStore) {
		ctx := context.Background()
		name := "claim-" + randHex(8)
		var captures []store.SnapshotCapture
		for _, owner := range []string{"first", "second"} {
			sb := &store.SandboxRecord{
				TenantID:      owner,
				SandboxID:     owner + name,
				ExecutionID:   1,
				LifecycleID:   owner + "-life",
				CurrentSlotID: owner + "-slot",
				State:         store.SandboxStateRunning,
			}
			if err := meta.CreateSandbox(ctx, sb); err != nil {
				t.Fatal(err)
			}
			defer meta.DeleteSandbox(ctx, sb.SandboxID)
			captures = append(captures, store.SnapshotCapture{
				TenantID:    owner,
				SourceID:    sb.SandboxID,
				SnapshotID:  name,
				LifecycleID: sb.LifecycleID,
				ExecutionID: 1,
				SlotID:      sb.CurrentSlotID,
				Kind:        protocol.SnapshotKindPersistent,
			})
		}
		pending, err := meta.GetSandbox(ctx, captures[0].SourceID)
		if err != nil {
			t.Fatal(err)
		}
		pending.PendingSnapshotID = name + "-pending"
		if err := meta.SaveSandbox(ctx, pending); err != nil {
			t.Fatal(err)
		}
		competing := captures[1]
		competing.SnapshotID = pending.PendingSnapshotID
		if _, err := meta.ClaimSnapshot(ctx, competing); !errors.Is(err, store.ErrSnapshotExists) {
			t.Fatal("took a pending suspend target")
		}
		pending.PendingSnapshotID = ""
		if err := meta.SaveSandbox(ctx, pending); err != nil {
			t.Fatal(err)
		}
		type result struct {
			c   store.SnapshotCapture
			err error
		}
		results := make(chan result, 2)
		for _, c := range captures {
			go func() { _, err := meta.ClaimSnapshot(ctx, c); results <- result{c, err} }()
		}
		var winner, loser store.SnapshotCapture
		for range captures {
			r := <-results
			switch {
			case r.err == nil:
				winner = r.c
			case errors.Is(r.err, store.ErrSnapshotExists):
				loser = r.c
			default:
				t.Fatal(r.err)
			}
		}
		if winner.SourceID == "" || loser.SourceID == "" {
			t.Fatal("expected one successful reservation")
		}
		if id, err := meta.UnpublishedSnapshot(ctx); err != nil || id != name {
			t.Fatal("pending capture is missing from GC barrier")
		}
		second := winner
		second.SnapshotID = name + "-second"
		if _, err := meta.ClaimSnapshot(ctx, second); !errors.Is(err, store.ErrTransitionLocked) {
			t.Fatal("started another capture before the first one finished")
		}
		snap := &store.SnapshotRecord{
			SourceExecutionID: winner.ExecutionID,
			CarrierTier:       "default",
			ManifestDigest:    storetest.ManifestDigest,
			SnapshotID:        name,
			TenantID:          winner.TenantID,
			SourceSandboxID:   winner.SourceID,
			Kind:              winner.Kind,
		}
		if err := meta.PublishSnapshot(ctx, loser, snap, nil); !errors.Is(err, store.ErrStaleExecutionFence) {
			t.Fatal("wrong owner published capture")
		}
		fail := errors.New("injected publication failure")
		if err := meta.PublishSnapshot(ctx, winner, snap, func() (store.WebhookEvent, error) { return store.WebhookEvent{}, fail }); !errors.Is(err, fail) {
			t.Fatalf("publication failure: %v", err)
		}
		if _, err := meta.GetSnapshot(ctx, name); !errors.Is(err, store.ErrNotFound) {
			t.Fatal("failed publication left metadata")
		}
		if done, err := meta.ClaimSnapshot(ctx, winner); err != nil || done {
			t.Fatal("could not rejoin interrupted capture")
		}
		if err := meta.PublishSnapshot(ctx, winner, snap, nil); err != nil {
			t.Fatal(err)
		}
		if done, err := meta.ClaimSnapshot(ctx, winner); err != nil || !done {
			t.Fatal("did not identify completed capture")
		}
		if err := meta.PublishSnapshot(ctx, winner, snap, nil); !errors.Is(err, store.ErrSnapshotExists) {
			t.Fatal("duplicate publication accepted")
		}
		sb, err := meta.GetSandbox(ctx, winner.SourceID)
		if err != nil || sb.PendingPersistentSnapshotID != "" {
			t.Fatal("publication left a pending capture")
		}
		if err := meta.DeleteSnapshot(ctx, name); err != nil {
			t.Fatal(err)
		}
		if _, err := meta.ClaimSnapshot(ctx, loser); !errors.Is(err, store.ErrSnapshotExists) {
			t.Fatal("reused a collected storage name")
		}
	})
}

func TestRejectIncompleteSnapshotPublication(t *testing.T) {
	withMetadataStores(t, func(t *testing.T, meta store.MetadataStore) {
		ctx := t.Context()
		c := store.SnapshotCapture{
			SnapshotID:  randHex(8),
			TenantID:    "tenant",
			SourceID:    randHex(8),
			LifecycleID: "life",
			SlotID:      "slot",
			ExecutionID: 4,
			Kind:        protocol.SnapshotKindSessionSuspend,
		}
		source := &store.SandboxRecord{
			SandboxID: c.SourceID, TenantID: c.TenantID, LifecycleID: c.LifecycleID,
			CurrentSlotID: c.SlotID, ExecutionID: c.ExecutionID,
			State: store.SandboxStateSuspending, PendingSnapshotID: c.SnapshotID,
		}
		if err := meta.CreateSandbox(ctx, source); err != nil {
			t.Fatal(err)
		}
		defer meta.DeleteSandbox(ctx, c.SourceID)
		if _, err := meta.ClaimSnapshot(ctx, c); err != nil {
			t.Fatal(err)
		}
		current := store.SnapshotRecord{
			SnapshotID:        c.SnapshotID,
			TenantID:          c.TenantID,
			SourceSandboxID:   c.SourceID,
			SourceExecutionID: c.ExecutionID,
			Kind:              c.Kind,
			CarrierTier:       protocol.DefaultCarrierTier,
			ManifestDigest:    storetest.ManifestDigest,
		}
		for name, omit := range map[string]func(*store.SnapshotRecord){
			"tenant":    func(s *store.SnapshotRecord) { s.TenantID = "" },
			"execution": func(s *store.SnapshotRecord) { s.SourceExecutionID = 0 },
			"tier":      func(s *store.SnapshotRecord) { s.CarrierTier = "" },
			"digest":    func(s *store.SnapshotRecord) { s.ManifestDigest = "" },
		} {
			incomplete := current
			omit(&incomplete)
			if err := meta.PublishSnapshot(ctx, c, &incomplete, nil); err == nil {
				t.Fatalf("published without %s", name)
			}
		}
		if err := meta.PublishSnapshot(ctx, c, &current, nil); err != nil {
			t.Fatalf("valid retry after rejected publication: %v", err)
		}
		if err := meta.DeleteSnapshot(ctx, c.SnapshotID); err != nil {
			t.Fatal(err)
		}
	})
}
