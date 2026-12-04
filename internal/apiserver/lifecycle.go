package apiserver

import (
	"context"
	"fmt"
	"time"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/telemetry"
	"go.opentelemetry.io/otel/attribute"

	"google.golang.org/grpc"
)

func (s *Server) UpdateSandboxTimeout(ctx context.Context, sandboxID string, idleTimeoutSeconds int64) (*store.SandboxRecord, error) {
	if idleTimeoutSeconds < 0 {
		return nil, fmt.Errorf("idleTimeoutSeconds must be non-negative")
	}
	unlock, err := s.lockExecution(ctx, sandboxID)
	if err != nil {
		return nil, err
	}
	defer unlock()
	sbx, err := s.sandbox(ctx, sandboxID)
	if err != nil {
		return nil, err
	}
	if sbx.IdleTimeoutSeconds == idleTimeoutSeconds {
		return sbx, nil
	}
	sbx.IdleTimeoutSeconds = idleTimeoutSeconds
	if err := s.cfg.Meta.SaveSandboxWithEvent(ctx, sbx, recordEvent("sandbox.timeout.updated", sbx, publicSandbox)); err != nil {
		return nil, err
	}
	s.wakeWebhookWorker()
	return sbx, nil
}

// A session-scoped lock covers checkpoint, upload and commit, regardless of their duration.
func (s *Server) lockExecution(ctx context.Context, id string) (func(), error) {
	ctx, span := telemetry.StartSpan(ctx, "kontinue-apiserver", "apiserver.acquire_execution_lock",
		attribute.String(telemetry.AttrSandboxID, id))
	release, ok, err := s.cfg.Meta.TryLeader(ctx, "sandbox/"+id)
	if err == nil && !ok {
		err = store.ErrTransitionLocked
	}
	telemetry.EndSpan(span, err)
	return release, err
}

// SuspendSandbox checkpoints a running sandbox via Kubelet's native /checkpoint API,
// diffs 2MiB chunks against its parent template, releases 100% of container RAM, and marks it SUSPENDED.
func (s *Server) SuspendSandbox(ctx context.Context, sandboxID string) (*store.SnapshotRecord, error) {
	return s.suspendSandbox(ctx, sandboxID, nil)
}

func (s *Server) suspendSandbox(ctx context.Context, sandboxID string, observed *store.SandboxRecord) (_ *store.SnapshotRecord, retErr error) {
	ctx, span := telemetry.StartSpan(ctx, "kontinue-apiserver", "apiserver.suspend_sandbox",
		attribute.String(telemetry.AttrSandboxID, sandboxID),
	)

	defer func() { telemetry.EndSpan(span, retErr) }()

	unlock, err := s.lockExecution(ctx, sandboxID)
	if err != nil {
		retErr = err
		return nil, err
	}
	defer unlock()

	sbx, err := s.sandbox(ctx, sandboxID)
	if err != nil {
		retErr = err
		return nil, err
	}
	if sbx.PendingFork != nil || sbx.PendingPersistentSnapshotID != "" {
		return nil, store.ErrTransitionLocked
	}
	if observed != nil && (sbx.ExecutionID != observed.ExecutionID || sbx.State != observed.State || sbx.LifecycleID != observed.LifecycleID) {
		return nil, store.ErrStaleExecutionFence
	}
	if sbx.State == store.SandboxStateSuspended && sbx.ActiveSnapshotID != "" {
		if err := s.finishSuspendRelease(ctx, sbx); err != nil {
			return nil, err
		}
		return s.cfg.Meta.GetSnapshot(ctx, sbx.ActiveSnapshotID)
	}
	if sbx.State != store.SandboxStateRunning && sbx.State != store.SandboxStateSuspending {
		return nil, fmt.Errorf("cannot suspend sandbox in state %s", sbx.State)
	}
	route, err := s.routeForExecution(ctx, sbx)
	if err != nil {
		return nil, err
	}
	if err := s.cfg.Catalog.DrainRoute(ctx, *route, sbx.PlacementWriter); err != nil {
		return nil, err
	}

	if sbx.State == store.SandboxStateRunning {
		sbx.State = store.SandboxStateSuspending
		sbx.PendingSnapshotID = "snap-susp-" + randHex(12)
		if err := s.cfg.Meta.SaveSandbox(ctx, sbx); err != nil {
			return nil, err
		}
	}
	if sbx.PendingSnapshotID == "" {
		return nil, fmt.Errorf("suspending sandbox has no pending snapshot")
	}
	snapRec, err := s.captureSandbox(ctx, sbx, route, sbx.PendingSnapshotID, protocol.SnapshotKindSessionSuspend, checkpointCaptureIfMissing)
	if err != nil {
		return nil, err
	}

	if err := s.commitSuspendedSnapshot(ctx, sbx, snapRec, route.NodeID); err != nil {
		return nil, err
	}
	return snapRec, nil
}

func (s *Server) commitSuspendedSnapshot(ctx context.Context, sbx *store.SandboxRecord, snapRec *store.SnapshotRecord, originNodeID string) error {
	previous := sbx.ActiveSnapshotID
	sbx.State = store.SandboxStateSuspended
	sbx.ActiveSnapshotID = snapRec.SnapshotID
	sbx.PendingSnapshotID = ""
	sbx.OriginNodeID = originNodeID
	// Preserve the old allocation until node cleanup is acknowledged.
	if err := s.cfg.Meta.SaveSandboxWithEvent(ctx, sbx, recordEvent("sandbox.suspended", snapRec, publicSnapshot)); err != nil {
		return err
	}
	s.wakeWebhookWorker()
	if previous != "" {
		if snap, err := s.cfg.Meta.GetSnapshot(ctx, previous); err == nil && snap.Kind == protocol.SnapshotKindSessionSuspend {
			_ = s.cfg.Meta.MarkSnapshotSuperseded(ctx, previous)
		}
	}
	return s.finishSuspendRelease(ctx, sbx)
}

func (s *Server) finishSuspendRelease(ctx context.Context, sbx *store.SandboxRecord) error {
	if sbx.CurrentSlotID == "" {
		return nil
	}
	if err := s.releaseExecution(ctx, sbx); err != nil {
		return err
	}
	sbx.CurrentNodeID = ""
	sbx.CurrentSlotID = ""
	sbx.PodIP = ""
	return s.cfg.Meta.SaveSandbox(ctx, sbx)
}

func (s *Server) releaseExecution(ctx context.Context, sbx *store.SandboxRecord) error {
	route, err := s.routeForExecution(ctx, sbx)
	if err != nil {
		return err
	}
	nc, err := s.nodeClient(ctx, route.NodeID, route.NodeGRPCAddr)
	if err != nil {
		return err
	}
	releaseCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	released, err := nc.ReleaseSlot(releaseCtx, &protocol.ReleaseSlotRequest{
		SlotID:      sbx.CurrentSlotID,
		SandboxID:   sbx.SandboxID,
		ExecutionID: sbx.ExecutionID,
		LifecycleID: sbx.LifecycleID,
		ReuseSlot:   s.cfg.ReuseSlots,
	}, grpc.WaitForReady(true))
	if err != nil {
		return err
	}
	if !released.Released {
		return fmt.Errorf("slot %s release is unconfirmed", sbx.CurrentSlotID)
	}
	if !s.cfg.ReuseSlots && s.cfg.Replenisher != nil {
		return s.cfg.Replenisher.DeleteTaintedPod(ctx, sbx.CarrierPodNamespace, sbx.CarrierPodName, released.PodUID)
	}
	return nil
}
