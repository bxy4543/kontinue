package apiserver

import (
	"context"
	"errors"
	"time"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/telemetry"
	"go.opentelemetry.io/otel/attribute"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ResumeSandbox wakes a SUSPENDED sandbox on OriginNode (L2 NVMe hit) or cross-node (L3 ArenaFS + P2P)
// under a strictly incremented ExecutionID fence.
func (s *Server) ResumeSandbox(ctx context.Context, sandboxID string) (*store.SandboxRecord, error) {
	ctx, span := telemetry.StartSpan(ctx, "kontinue-apiserver", "apiserver.resume_sandbox",
		attribute.String(telemetry.AttrSandboxID, sandboxID),
	)
	var retErr error
	defer func() { telemetry.EndSpan(span, retErr) }()

	lock, err := s.lockActivation(ctx, sandboxID)
	if err != nil {
		if errors.Is(err, store.ErrTransitionLocked) {
			if _, lookupErr := s.sandbox(ctx, sandboxID); lookupErr != nil {
				return nil, lookupErr
			}
		}
		return nil, err
	}
	defer lock.close()

	sbx, err := s.sandbox(ctx, sandboxID)
	if err != nil {
		retErr = err
		return nil, err
	}
	if sbx.State == store.SandboxStateRunning {
		return s.replaySandbox(ctx, sbx)
	}

	if sbx.State == store.SandboxStateCreating || sbx.State == store.SandboxStateResuming {
		return s.advanceActivation(ctx, sbx, lock)
	}
	if sbx.State != store.SandboxStateSuspended || sbx.PendingFork != nil {
		return nil, store.ErrTransitionLocked
	}
	if err := s.finishSuspendRelease(ctx, sbx); err != nil {
		return nil, err
	}

	sbx.State = store.SandboxStateResuming
	sbx.ExecutionID++
	sbx.LifecycleID = "life-" + randHex(6)
	if err := s.cfg.Meta.SaveSandbox(ctx, sbx); err != nil {
		return nil, err
	}
	return s.advanceActivation(ctx, sbx, lock)
}

// A retry can find RUNNING metadata after route publication failed.
func (s *Server) replaySandbox(ctx context.Context, sb *store.SandboxRecord) (*store.SandboxRecord, error) {
	if sb.State == store.SandboxStateRunning {
		if err := s.ensureRunningRoute(ctx, sb); err != nil {
			return nil, err
		}
	}
	return sb, nil
}

func sameRouteExecution(r *protocol.RouteRecord, sb *store.SandboxRecord) bool {
	return r.SandboxID == sb.SandboxID && r.ExecutionID == sb.ExecutionID && r.LifecycleID == sb.LifecycleID && r.SlotID == sb.CurrentSlotID && r.NodeID == sb.CurrentNodeID
}

func matchesRunningRoute(r *protocol.RouteRecord, sb *store.SandboxRecord) bool {
	// Worker-published routes without a digest authorize through the API.
	return sameRouteExecution(r, sb) && r.PodIP == sb.PodIP &&
		(r.AccessDigest == "" || r.AccessDigest == protocol.AccessDigest(sb.AccessToken)) &&
		r.OwnerKey == store.OwnerKey(*r)
}

// Call with the lifecycle lock held. A newer or competing execution keeps its
// fence. A missing or obsolete route requires a direct check of the recorded guest.
func (s *Server) ensureRunningRoute(ctx context.Context, sbx *store.SandboxRecord) error {
	existing, err := s.cfg.Catalog.GetRoute(ctx, sbx.SandboxID)
	switch {
	case err == nil:
		if matchesRunningRoute(existing, sbx) {
			report, err := s.cfg.Catalog.ExecutionReport(ctx, *existing)
			if errors.Is(err, store.ErrNotFound) || (err == nil && report.State != store.OwnerReady) {
				return status.Error(codes.Unavailable, "worker has not confirmed route ownership")
			}
			return err
		}
		if existing.ExecutionID >= sbx.ExecutionID && !sameRouteExecution(existing, sbx) {
			return store.ErrStaleExecutionFence
		}
	case !errors.Is(err, store.ErrNotFound):
		return err
	}
	r, err := s.recordedExecutionRoute(ctx, sbx)
	if errors.Is(err, store.ErrNotFound) {
		return status.Error(codes.Unavailable, "worker heartbeat unavailable")
	}
	if err != nil {
		return err
	}
	health, err := s.ktdClient.Health(ctx, sbx.PodIP, sbx.AccessToken)
	if err != nil {
		return err
	}
	if health.SandboxID != sbx.SandboxID || health.ExecutionID != sbx.ExecutionID || (health.LifecycleID != "" && health.LifecycleID != sbx.LifecycleID) || !health.Healthy || health.Frozen {
		return store.ErrStaleExecutionFence
	}
	r.AccessDigest = protocol.AccessDigest(sbx.AccessToken)
	r.OwnerKey = store.OwnerKey(*r)
	return s.cfg.Catalog.PublishRoute(ctx, *r)
}

func (s *Server) routeForExecution(ctx context.Context, sbx *store.SandboxRecord) (*protocol.RouteRecord, error) {
	if existing, err := s.cfg.Catalog.GetRoute(ctx, sbx.SandboxID); err == nil {
		if !sameRouteExecution(existing, sbx) {
			return nil, store.ErrStaleExecutionFence
		}
		return existing, nil
	} else if !errors.Is(err, store.ErrNotFound) {
		return nil, err
	}
	if sbx.PodIP == "" || sbx.CurrentNodeID == "" {
		return nil, store.ErrNotFound
	}
	return s.recordedExecutionRoute(ctx, sbx)
}

func (s *Server) recordedExecutionRoute(ctx context.Context, sbx *store.SandboxRecord) (*protocol.RouteRecord, error) {
	nodes, err := s.cfg.Catalog.ListHealthyNodes(ctx)
	if err != nil {
		return nil, err
	}
	var nodeIP, grpcAddr string
	for _, n := range nodes {
		if n.NodeID == sbx.CurrentNodeID {
			nodeIP = n.NodeIP
			grpcAddr = n.GRPCAddr
			break
		}
	}
	if grpcAddr == "" {
		return nil, store.ErrNotFound
	}
	route := &protocol.RouteRecord{
		SandboxID:      sbx.SandboxID,
		ExecutionID:    sbx.ExecutionID,
		LifecycleID:    sbx.LifecycleID,
		NodeID:         sbx.CurrentNodeID,
		NodeIP:         nodeIP,
		NodeGRPCAddr:   grpcAddr,
		SlotID:         sbx.CurrentSlotID,
		CarrierPodName: sbx.CarrierPodName,
		PodNamespace:   sbx.CarrierPodNamespace,
		PodIP:          sbx.PodIP,
		StartedAt:      time.Now().UTC(),
	}
	return route, nil
}
