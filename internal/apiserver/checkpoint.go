package apiserver

import (
	"context"
	"errors"
	"fmt"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

func (s *Server) CreatePersistentSnapshot(ctx context.Context, sandboxID, requestedID string) (*store.SnapshotRecord, error) {
	return s.createPersistentSnapshot(ctx, sandboxID, requestedID, "")
}

func (s *Server) createPersistentSnapshot(ctx context.Context, sandboxID, requestedID, observedLife string) (*store.SnapshotRecord, error) {
	if requestedID != "" && !protocol.ValidSnapshotID(requestedID) {
		return nil, errInvalidSnapshotID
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
	if observedLife != "" && (sbx.LifecycleID != observedLife || sbx.PendingPersistentSnapshotID != requestedID) {
		return nil, store.ErrStaleExecutionFence
	}
	if sbx.State != store.SandboxStateRunning {
		return nil, store.ErrTransitionLocked
	}
	snapshotID := requestedID
	if snapshotID == "" {
		snapshotID = sbx.PendingPersistentSnapshotID
	}
	if snapshotID == "" {
		snapshotID = "snap-persistent-" + randHex(12)
	}
	return s.captureSandbox(ctx, sbx, nil, snapshotID, protocol.SnapshotKindPersistent, checkpointCaptureIfMissing)
}

type checkpointMode int

const (
	checkpointCaptureIfMissing checkpointMode = iota
	checkpointRecoverOnly
)

func (s *Server) captureSandbox(ctx context.Context, sbx *store.SandboxRecord, route *protocol.RouteRecord, newSnapID string, kind protocol.SnapshotKind, mode checkpointMode) (*store.SnapshotRecord, error) {
	prep := &protocol.PrepareCheckpointRequest{
		SandboxID:        sbx.SandboxID,
		ExecutionID:      sbx.ExecutionID,
		LifecycleID:      sbx.LifecycleID,
		TemplateID:       sbx.TemplateID,
		BaseImage:        sbx.BaseImage,
		SlotID:           sbx.CurrentSlotID,
		PodNamespace:     sbx.CarrierPodNamespace,
		PodName:          sbx.CarrierPodName,
		TargetSnapshotID: newSnapID,
		ParentSnapshotID: sbx.ActiveSnapshotID,
		Kind:             kind,
		BootstrapToken:   sbx.BootstrapToken,
	}
	return s.withSnapshotClaim(ctx, prep, sbx.TenantID, func(c store.SnapshotCapture) (*store.SnapshotRecord, error) {
		if route == nil {
			var err error
			route, err = s.routeForExecution(ctx, sbx)
			if err != nil {
				return nil, err
			}
		}
		prep.PodIP = route.PodIP
		return s.publishCheckpoint(ctx, prep, c, route.NodeID, route.NodeIP, route.NodeGRPCAddr, route.NodeGRPCAddr, mode, checkpointDefaults{tier: sbx.Tier, egressPolicy: sbx.EgressPolicy})
	})
}

func (s *Server) withSnapshotClaim(ctx context.Context, prep *protocol.PrepareCheckpointRequest, owner string, publish func(store.SnapshotCapture) (*store.SnapshotRecord, error)) (*store.SnapshotRecord, error) {
	releaseSnapshots, err := s.cfg.Meta.LockSnapshotSet(ctx, false)
	if err != nil {
		return nil, err
	}
	defer releaseSnapshots()
	if owner == "" {
		owner = localTenant
	}
	capture := store.SnapshotCapture{
		SnapshotID:  prep.TargetSnapshotID,
		SourceID:    prep.SandboxID,
		TenantID:    owner,
		LifecycleID: prep.LifecycleID,
		ExecutionID: prep.ExecutionID,
		SlotID:      prep.SlotID,
		Kind:        prep.Kind,
	}
	published, err := s.cfg.Meta.ClaimSnapshot(ctx, capture)
	if err != nil {
		return nil, err
	}
	if published {
		snap, err := s.cfg.Meta.GetSnapshot(ctx, capture.SnapshotID)
		if errors.Is(err, store.ErrNotFound) || (err == nil && (!capture.MatchesSnapshot(snap) || snap.BootstrapToken != prep.BootstrapToken || (prep.Kind == protocol.SnapshotKindPersistent && snap.Superseded))) {
			return nil, store.ErrSnapshotExists
		}
		return snap, err
	}
	return publish(capture)
}

type checkpointDefaults struct {
	tier         string
	egressPolicy *protocol.EgressPolicy
}

func (s *Server) publishCheckpoint(ctx context.Context, prep *protocol.PrepareCheckpointRequest, capture store.SnapshotCapture, nodeID, nodeIP, grpcAddr, peerAddr string, mode checkpointMode, defaults checkpointDefaults) (*store.SnapshotRecord, error) {
	nodeClient, err := s.nodeClient(ctx, nodeID, grpcAddr)
	if err != nil {
		return nil, err
	}
	newSnapID := prep.TargetSnapshotID
	query := &protocol.GetLatestSnapshotResultRequest{SnapshotID: newSnapID, Expected: prep}
	snapRes, err := nodeClient.GetLatestSnapshotResult(ctx, query)
	if err != nil {
		return nil, err
	}
	if !snapRes.Found {
		if mode == checkpointRecoverOnly {
			return nil, nil
		}
		if _, err := nodeClient.PrepareCheckpoint(ctx, prep); err != nil {
			return nil, err
		}

		kubeletPort := s.lookupNodeKubeletPort(ctx, nodeID)
		if _, err := s.cfg.Kubelet.CheckpointContainer(ctx, nodeIP, kubeletPort,
			prep.PodNamespace, prep.PodName, protocol.ContainerNameSandbox, 60); err != nil {
			return nil, err
		}

		snapRes, err = nodeClient.GetLatestSnapshotResult(ctx, query)
		if err != nil {
			return nil, fmt.Errorf("fetch snapshot %s: %w", newSnapID, err)
		}
		if !snapRes.Found {
			return nil, fmt.Errorf("snapshot %s is unavailable", newSnapID)
		}

	}

	if defaults.tier == "" {
		defaults.tier = protocol.DefaultCarrierTier
	}
	snapRec := &store.SnapshotRecord{
		CarrierTier:       defaults.tier,
		EgressPolicy:      defaults.egressPolicy.Clone(),
		SnapshotID:        newSnapID,
		TenantID:          capture.TenantID,
		Kind:              prep.Kind,
		TemplateID:        prep.TemplateID,
		SourceSandboxID:   prep.SandboxID,
		SourceExecutionID: capture.ExecutionID,
		ParentSnapshotID:  prep.ParentSnapshotID,
		BaseImage:         prep.BaseImage,
		ManifestURI:       snapRes.ManifestURI,
		OriginNodeID:      nodeID,
		OriginPeerAddr:    peerAddr,
		TotalMemoryBytes:  snapRes.Manifest.PagesImgTotalSize,
		DirtyMemoryBytes:  snapRes.Manifest.DirtyMemoryBytes,
		DirtyChunks:       snapRes.Manifest.DirtyChunkCount,
		ReusedChunks:      snapRes.Manifest.ReusedChunkCount,
		BootstrapToken:    prep.BootstrapToken,
		Fingerprint:       snapRes.Manifest.Fingerprint,
	}
	snapRec.ManifestDigest, err = snapRes.Manifest.CheckpointDigest()
	if err != nil {
		return nil, err
	}
	if err := snapRec.ValidateManifest(&snapRes.Manifest); err != nil {
		return nil, err
	}
	var event store.WebhookBuilder
	if prep.Kind == protocol.SnapshotKindPersistent {
		event = recordEvent("sandbox.snapshot.created", snapRec, publicSnapshot)
	}
	if err := s.cfg.Meta.PublishSnapshot(ctx, capture, snapRec, event); err != nil {
		return nil, err
	}
	if event != nil {
		s.wakeWebhookWorker()
	}
	return snapRec, nil
}

// A lost runtime may have completed the checkpoint before its owner went away.
// Consult the original node's durable result without asking kubelet to capture again.
func (s *Server) recoverPendingCheckpoint(ctx context.Context, sb *store.SandboxRecord, id string, kind protocol.SnapshotKind) (*store.SnapshotRecord, error) {
	return s.captureSandbox(ctx, sb, nil, id, kind, checkpointRecoverOnly)
}
