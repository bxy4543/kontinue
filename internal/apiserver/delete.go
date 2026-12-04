package apiserver

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"

	"google.golang.org/grpc"
)

func (s *Server) DeleteSandbox(ctx context.Context, sandboxID string) error {
	_, err := s.deleteSandbox(ctx, sandboxID)
	return err
}

func (s *Server) deleteSandbox(ctx context.Context, sandboxID string) (bool, error) {
	unlock, err := s.lockExecution(ctx, sandboxID)
	if errors.Is(err, store.ErrTransitionLocked) {
		// Only a tenant that can see this sandbox may observe a busy lifecycle.
		if _, lookupErr := s.sandbox(ctx, sandboxID); lookupErr != nil {
			if errors.Is(lookupErr, store.ErrNotFound) {
				return false, nil
			}
			return false, lookupErr
		}
	}
	if err != nil {
		return false, err
	}
	defer unlock()
	sbx, err := s.sandbox(ctx, sandboxID)
	if errors.Is(err, store.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if sbx.PendingFork != nil && sbx.State != store.SandboxStateFailed {
		return false, store.ErrTransitionLocked
	}
	observed := *sbx
	if sbx.State != store.SandboxStateDeleting {
		sbx.State = store.SandboxStateDeleting
		if err := s.cfg.Meta.SaveSandbox(ctx, sbx); err != nil {
			return false, err
		}
	}
	if err := s.finishDelete(ctx, sbx, &observed); err != nil {
		return false, err
	}
	return true, nil
}

// finishDelete runs with the lifecycle lock and can replay a node release receipt.
func (s *Server) finishDelete(ctx context.Context, sbx, observed *store.SandboxRecord) error {
	if err := s.releaseForDeletion(ctx, sbx); err != nil {
		return err
	}
	event, err := store.NewWebhookEvent("sandbox.deleted", publicSandbox(observed))
	if err != nil {
		return err
	}
	added, err := s.cfg.Meta.DeleteSandboxWithEvent(ctx, sbx.SandboxID, event)
	if added {
		s.wakeWebhookWorker()
	}
	return err
}

func (s *Server) releaseForDeletion(ctx context.Context, sbx *store.SandboxRecord) error {
	if sbx.PendingPlacement != nil {
		if sbx.PendingPlacement.HydrationStarted {
			if err := s.cfg.Catalog.FinishReservation(ctx, sbx.LifecycleID, false); err != nil {
				return err
			}
			return s.releasePendingPlacement(ctx, sbx)
		}
		return s.cfg.Catalog.FinishReservation(ctx, sbx.LifecycleID, true)
	}
	if err := s.cfg.Catalog.FinishReservation(ctx, sbx.LifecycleID, sbx.CurrentSlotID == ""); err != nil {
		return err
	}
	if sbx.CurrentSlotID != "" {
		if err := s.cfg.Catalog.DrainRoute(ctx, protocol.RouteRecord{
			SandboxID:   sbx.SandboxID,
			SlotID:      sbx.CurrentSlotID,
			ExecutionID: sbx.ExecutionID,
			LifecycleID: sbx.LifecycleID,
		}, sbx.PlacementWriter); err != nil {
			return err
		}
		if err := s.releaseExecution(ctx, sbx); err != nil {
			return err
		}
	}
	return s.supersedeDeleteSnapshots(ctx, sbx)
}

func (s *Server) supersedeDeleteSnapshots(ctx context.Context, sbx *store.SandboxRecord) error {
	candidates := []struct {
		id   string
		kind protocol.SnapshotKind
	}{
		{id: sbx.ActiveSnapshotID, kind: protocol.SnapshotKindSessionSuspend},
		{id: sbx.PendingSnapshotID, kind: protocol.SnapshotKindSessionSuspend},
	}
	if sbx.PendingFork != nil {
		candidates = append(candidates, struct {
			id   string
			kind protocol.SnapshotKind
		}{
			id:   sbx.PendingFork.SnapshotID,
			kind: protocol.SnapshotKindLiveFork,
		})
	}
	seen := make(map[string]struct{}, len(candidates))
	for _, candidate := range candidates {
		if candidate.id == "" {
			continue
		}
		if _, ok := seen[candidate.id]; ok {
			continue
		}
		seen[candidate.id] = struct{}{}
		snap, err := s.cfg.Meta.GetSnapshot(ctx, candidate.id)
		if errors.Is(err, store.ErrNotFound) {
			continue
		}
		if err != nil {
			return err
		}
		if snap.Kind == candidate.kind {
			if err := s.cfg.Meta.MarkSnapshotSuperseded(ctx, candidate.id); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *Server) releasePendingPlacement(ctx context.Context, sbx *store.SandboxRecord) error {
	p := sbx.PendingPlacement
	if p == nil {
		return nil
	}
	node, err := s.nodeClient(ctx, p.Slot.NodeID, p.Slot.NodeGRPCAddr)
	if err != nil {
		return err
	}
	releaseCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	released, err := node.ReleaseSlot(releaseCtx, &protocol.ReleaseSlotRequest{
		SlotID:      p.Slot.SlotID,
		SandboxID:   sbx.SandboxID,
		PodUID:      p.Slot.PodUID,
		ExecutionID: sbx.ExecutionID,
		LifecycleID: sbx.LifecycleID,
		ReuseSlot:   s.cfg.ReuseSlots,
	}, grpc.WaitForReady(true))
	if err != nil {
		return err
	}
	if !released.Released {
		return fmt.Errorf("slot %s release is unconfirmed", p.Slot.SlotID)
	}
	if !s.cfg.ReuseSlots && s.cfg.Replenisher != nil {
		return s.cfg.Replenisher.DeleteTaintedPod(ctx, p.Slot.PodNamespace, p.Slot.PodName, released.PodUID)
	}
	return nil
}
