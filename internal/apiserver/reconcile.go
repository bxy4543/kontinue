package apiserver

import (
	"context"
	"errors"
	"log"
	"time"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

// StartBackgroundWorkers dispatches queued webhooks and runs lifecycle reconciliation and GC.
func (s *Server) StartBackgroundWorkers(ctx context.Context, sweepInterval time.Duration) {
	for range cap(s.webhookWake) {
		go s.runWebhookWorker(ctx)
	}
	if sweepInterval <= 0 {
		sweepInterval = 5 * time.Second
	}
	go func() {
		ticker := time.NewTicker(sweepInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				s.RunEvictionAndGCSweep(ctx)
			}
		}
	}()
}

func (s *Server) RunEvictionAndGCSweep(ctx context.Context) {
	release, leader, err := s.cfg.Meta.TryLeader(ctx, protocol.LeaderEvictor)
	if err != nil || !leader {
		return
	}
	defer release()

	if err := s.cfg.Meta.PruneSandboxDeleteReceipts(ctx); err != nil && ctx.Err() == nil {
		log.Printf("prune expired sandbox deletion receipts: %v", err)
	}
	s.reconcileTemplateBuilds(ctx)
	now := time.Now().UTC()
	running, err := s.cfg.Meta.ListSandboxesToSweep(ctx)
	if err == nil {
		for _, sbx := range running {
			if sbx.State == store.SandboxStateDeleting {
				s.reconcileDelete(ctx, &sbx)
				continue
			}
			if sbx.State == store.SandboxStateFailed {
				s.reconcileFailed(ctx, &sbx)
				continue
			}
			if sbx.State == store.SandboxStateResuming || sbx.State == store.SandboxStateCreating {
				_, _ = s.resumePending(ctx, &sbx)
				continue
			}
			if s.reconcileSandbox(ctx, &sbx) {
				continue
			}
			if sbx.PendingPersistentSnapshotID != "" {
				_, err := s.createPersistentSnapshot(ctx, sbx.SandboxID, sbx.PendingPersistentSnapshotID, sbx.LifecycleID)
				if err != nil && !errors.Is(err, store.ErrStaleExecutionFence) && !errors.Is(err, store.ErrTransitionLocked) {
					log.Printf("reconcile persistent snapshot %q: %v", sbx.PendingPersistentSnapshotID, err)
				}
				continue
			}
			if sbx.PendingFork != nil {
				_, _ = s.prepareFork(ctx, sbx.SandboxID, nil, sbx.PendingFork.OperationID)
				continue
			}
			if sbx.State == store.SandboxStateSuspending || sbx.State == store.SandboxStateSuspended {
				_, _ = s.suspendSandbox(ctx, sbx.SandboxID, &sbx)
				continue
			}
			if sbx.IdleTimeoutSeconds <= 0 {
				continue
			}
			if n, _ := s.cfg.Catalog.Inflight(ctx, sbx.SandboxID); n > 0 {
				continue
			}
			lastActive, ok, _ := s.cfg.Catalog.GetLastActive(ctx, sbx.SandboxID)
			if !ok {
				lastActive = sbx.UpdatedAt
			}
			if now.Sub(lastActive) >= time.Duration(sbx.IdleTimeoutSeconds)*time.Second {
				_, _ = s.suspendSandbox(ctx, sbx.SandboxID, &sbx)
			}
		}
	}

	s.reconcileForkEvents(ctx)
	if err := s.collectSnapshots(ctx); err != nil {
		log.Printf("snapshot GC: %v", err)
	}
}

func (s *Server) reconcileDelete(ctx context.Context, observed *store.SandboxRecord) {
	unlock, err := s.lockExecution(ctx, observed.SandboxID)
	if err != nil {
		return
	}
	defer unlock()
	current, err := s.cfg.Meta.GetSandbox(ctx, observed.SandboxID)
	if err == nil && current.State == store.SandboxStateDeleting && current.LifecycleID == observed.LifecycleID && current.ExecutionID == observed.ExecutionID {
		if err := s.finishDelete(ctx, current, current); err != nil {
			log.Printf("reconcile delete %s: %v", current.SandboxID, err)
		}
	}
}

func (s *Server) reconcileFailed(ctx context.Context, observed *store.SandboxRecord) {
	unlock, err := s.lockExecution(ctx, observed.SandboxID)
	if err != nil {
		return
	}
	defer unlock()
	current, err := s.cfg.Meta.GetSandbox(ctx, observed.SandboxID)
	if err != nil || current.State != store.SandboxStateFailed || current.ExecutionID != observed.ExecutionID || current.LifecycleID != observed.LifecycleID {
		return
	}
	if current.PendingPlacement != nil {
		if current.PendingPlacement.HydrationStarted {
			if err := s.releasePendingPlacement(ctx, current); err != nil {
				log.Printf("reconcile failed placement %s: %v", current.SandboxID, err)
				return
			}
		} else if err := s.cfg.Catalog.FinishReservation(ctx, current.LifecycleID, true); err != nil {
			log.Printf("return failed reservation %s: %v", current.SandboxID, err)
			return
		}
	} else if current.CurrentSlotID != "" {
		if err := s.releaseExecution(ctx, current); err != nil {
			log.Printf("release failed execution %s: %v", current.SandboxID, err)
			return
		}
	}
	current.PendingPlacement = nil
	current.CurrentNodeID = ""
	current.CurrentSlotID = ""
	current.CarrierPodNamespace = ""
	current.CarrierPodName = ""
	current.PodIP = ""
	current.PoolAllocation = ""
	if err := s.cfg.Meta.SaveSandbox(ctx, current); err != nil {
		log.Printf("persist released failed sandbox %s: %v", current.SandboxID, err)
	}
}

func (s *Server) reconcileSandbox(ctx context.Context, observed *store.SandboxRecord) bool {
	if observed.CurrentSlotID == "" || (observed.State != store.SandboxStateRunning && observed.State != store.SandboxStateSuspending) {
		return false
	}
	r := protocol.RouteRecord{SandboxID: observed.SandboxID, SlotID: observed.CurrentSlotID, ExecutionID: observed.ExecutionID, LifecycleID: observed.LifecycleID, NodeID: observed.CurrentNodeID}
	report, err := s.cfg.Catalog.ExecutionReport(ctx, r)
	if err != nil {
		return false
	}
	switch report.State {
	case store.OwnerReady:
		if observed.State != store.SandboxStateRunning {
			return false
		}
		if existing, err := s.cfg.Catalog.GetRoute(ctx, observed.SandboxID); err == nil && matchesRunningRoute(existing, observed) {
			return false
		}
	case store.OwnerFailed:
	default:
		return true
	}
	unlock, err := s.lockExecution(ctx, observed.SandboxID)
	if err != nil {
		return true
	}
	defer unlock()
	sb, err := s.cfg.Meta.GetSandbox(ctx, observed.SandboxID)
	if err != nil || sb.ExecutionID != r.ExecutionID || sb.LifecycleID != r.LifecycleID || sb.CurrentSlotID != r.SlotID || sb.CurrentNodeID != r.NodeID || sb.State != observed.State {
		return true
	}
	if report.State == store.OwnerReady {
		if err := s.ensureRunningRoute(ctx, sb); err != nil {
			log.Printf("repair route for %s: %v", sb.SandboxID, err)
		}
		return false
	}
	var pendingID string
	var kind protocol.SnapshotKind
	if sb.State == store.SandboxStateSuspending {
		pendingID, kind = sb.PendingSnapshotID, protocol.SnapshotKindSessionSuspend
	} else if sb.PendingPersistentSnapshotID != "" {
		pendingID, kind = sb.PendingPersistentSnapshotID, protocol.SnapshotKindPersistent
	} else if sb.PendingFork != nil {
		pendingID, kind = sb.PendingFork.SnapshotID, protocol.SnapshotKindLiveFork
	}
	if pendingID != "" {
		snapshot, err := s.recoverPendingCheckpoint(ctx, sb, pendingID, kind)
		if err != nil {
			log.Printf("recover checkpoint %q for sandbox %q: %v", pendingID, sb.SandboxID, err)
			return true
		}
		if snapshot != nil {
			if sb.State == store.SandboxStateSuspending {
				route, routeErr := s.routeForExecution(ctx, sb)
				if routeErr != nil {
					log.Printf("recover route for suspended sandbox %q: %v", sb.SandboxID, routeErr)
					return true
				}
				if commitErr := s.commitSuspendedSnapshot(ctx, sb, snapshot, route.NodeID); commitErr != nil {
					log.Printf("commit recovered suspend for sandbox %q: %v", sb.SandboxID, commitErr)
					return true
				}
			}
			return false
		}
	}
	sb.PendingPersistentSnapshotID = ""
	sb.State, sb.FailureReason = store.SandboxStateFailed, report.Reason
	if err := s.cfg.Meta.SaveSandbox(ctx, sb); err != nil {
		log.Printf("persist recovery failure for %s: %v", sb.SandboxID, err)
	} else {
		log.Printf("sandbox recovery failed sandbox=%q execution=%d detail=%q", sb.SandboxID, sb.ExecutionID, report.Reason)
	}
	return true
}
