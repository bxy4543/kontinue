package hydrator

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"time"

	"github.com/kontinue-sh/kontinue/internal/capturework"
	"github.com/kontinue-sh/kontinue/internal/node/arena"
	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
)

func (s *Service) PrepareCheckpoint(ctx context.Context, req *protocol.PrepareCheckpointRequest) (_ *protocol.PrepareCheckpointResponse, retErr error) {
	ctx, span := telemetry.StartSpan(ctx, "kontinued", "hydrator.prepare_checkpoint",
		attribute.String(telemetry.AttrSandboxID, req.SandboxID),
		attribute.String(telemetry.AttrSnapshotID, req.TargetSnapshotID),
	)
	defer func() { telemetry.EndSpan(span, retErr) }()

	s.mu.Lock()
	st := s.activeSlots[req.SlotID]
	s.mu.Unlock()
	if st == nil {
		return nil, fmt.Errorf("unknown slot %s", req.SlotID)
	}
	st.releaseMu.Lock()
	defer st.releaseMu.Unlock()
	s.mu.Lock()
	current := s.byContainer[st.ContainerID] == st
	s.mu.Unlock()
	if !current || st.Phase != activeExecution || !matchesCheckpointOwner(st, req) {
		return nil, store.ErrStaleExecutionFence
	}
	if st.Slot.NetworkReadyOnly {
		if err := s.bindCheckpointPlaceholder(ctx, st); err != nil {
			return nil, err
		}
	}
	s.mu.Lock()
	if pending := s.pendingCkpt[st.ContainerID]; pending != nil {
		pendingHash := checkpointRequestHash(pending)
		requestHash := checkpointRequestHash(req)
		if pendingHash != requestHash {
			completed := st.LastCheckpoint != nil && st.LastCheckpoint.RequestHash == pendingHash
			if !completed {
				s.mu.Unlock()
				return nil, status.Error(codes.Aborted, "another checkpoint is already in progress")
			}
		}
	}
	requestCopy := *req
	s.pendingCkpt[st.ContainerID] = &requestCopy
	s.mu.Unlock()
	return &protocol.PrepareCheckpointResponse{Accepted: true}, nil
}

// The standalone guest can serve on a confirmed Pod network before kubelet
// starts its placeholder. A native checkpoint needs the real CRI container ID.
func (s *Service) bindCheckpointPlaceholder(ctx context.Context, st *activeSlotState) error {
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	slot := st.Slot
	if err := s.confirmCarrier(ctx, slot); err != nil {
		return err
	}
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		list, err := s.cfg.Carriers.ListContainers(ctx, &runtimeapi.ListContainersRequest{
			Filter: &runtimeapi.ContainerFilter{
				PodSandboxId: slot.PodSandboxID,
				State:        &runtimeapi.ContainerStateValue{State: runtimeapi.ContainerState_CONTAINER_RUNNING},
			},
		})
		if err != nil {
			return err
		}
		for _, container := range list.GetContainers() {
			if container.GetMetadata().GetName() != protocol.ContainerNameSandbox ||
				container.PodSandboxId != slot.PodSandboxID || container.Labels[protocol.K8sLabelPodUID] != slot.PodUID {
				continue
			}
			resp, err := s.cfg.Carriers.ContainerStatus(ctx, &runtimeapi.ContainerStatusRequest{ContainerId: container.Id})
			if err != nil {
				return err
			}
			criStatus := resp.GetStatus()
			if criStatus == nil || criStatus.State != runtimeapi.ContainerState_CONTAINER_RUNNING {
				continue
			}
			slot.PlaceholderID = container.Id
			slot.ExpectedContainerHash = container.Labels[protocol.K8sLabelContainerHash]
			slot.LogPath = criStatus.LogPath
			slot.NetworkReadyOnly = false
			next := st.ownership
			next.Slot = slot
			if err := s.mapSlot(ctx, &activeSlotState{ownership: next}); err != nil {
				return err
			}
			if err := s.journal.write(next, false); err != nil {
				return err
			}
			// Readers of the slot identity either hold releaseMu or s.mu.
			s.mu.Lock()
			st.Slot = slot
			s.mu.Unlock()
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("wait for checkpoint placeholder: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}

// ExecuteCheckpoint is invoked by kontinue-cri-shim when Kubelet's native POST /checkpoint/{ns}/{pod}/{ctr} arrives.
func (s *Service) ExecuteCheckpoint(ctx context.Context, req *protocol.ExecuteCheckpointRequest) (_ *protocol.ExecuteCheckpointResponse, retErr error) {
	ctx, span := telemetry.StartSpan(ctx, "kontinued", "hydrator.execute_checkpoint",
		attribute.String("cri.container_id", req.ContainerID),
	)
	defer func() { telemetry.EndSpan(span, retErr) }()

	s.mu.Lock()
	active := s.byContainer[req.ContainerID]
	s.mu.Unlock()
	if active == nil {
		return nil, fmt.Errorf("unowned checkpoint container %s", req.ContainerID)
	}
	active.releaseMu.Lock()
	defer active.releaseMu.Unlock()
	s.mu.Lock()
	prep := s.pendingCkpt[req.ContainerID]
	current := s.byContainer[req.ContainerID] == active && active.Phase == activeExecution
	s.mu.Unlock()
	if !current {
		return nil, store.ErrStaleExecutionFence
	}

	if prep == nil {
		retErr = fmt.Errorf("no prepared checkpoint metadata found for container %s (%s/%s)", req.ContainerID, req.PodNamespace, req.PodName)
		return nil, retErr
	}
	span.SetAttributes(
		attribute.String(telemetry.AttrSandboxID, prep.SandboxID),
		attribute.String(telemetry.AttrSnapshotID, prep.TargetSnapshotID),
	)

	saved, err := s.replayCheckpoint(ctx, active, prep)
	if err != nil {
		return nil, err
	}
	if saved != nil {
		if req.KubeletLocation != "" {
			if err := s.cfg.Arena.WriteCheckpointDescriptor(req.KubeletLocation, &saved.Result.Manifest, saved.Result.ManifestURI); err != nil {
				return nil, err
			}
		}
		return &saved.Result, nil
	}
	if active.StagedCheckpoint != nil {
		return nil, fmt.Errorf("another checkpoint is awaiting publication: %w", store.ErrTransitionLocked)
	}
	// A replacement controller can adopt a running guest after its runtime
	// changes. Capture may only label new bytes with the launch identity.
	if !active.Fingerprint.CompatibleWith(s.cfg.Fingerprint) {
		return nil, status.Error(codes.FailedPrecondition, "worker fingerprint does not match the running execution")
	}
	raw, err := capturework.Begin(ctx, s.cfg.ScratchDir, prep.TargetSnapshotID)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err := raw.Close(); err != nil {
			slog.Warn("release raw checkpoint", "snapshot_id", prep.TargetSnapshotID, "error", err)
		}
	}()
	ctx = raw.Context(ctx)

	if exists, err := s.cfg.Arena.CheckpointManifestExists(ctx, prep.TargetSnapshotID); err != nil {
		return nil, err
	} else if exists {
		return nil, fmt.Errorf("snapshot %s already has a manifest without a matching receipt: %w", prep.TargetSnapshotID, store.ErrStaleExecutionFence)
	}
	ktdAddr := active.KtdEndpoint
	if ktdAddr == "" && prep.PodIP != "" {
		ktdAddr = prep.PodIP
		if _, _, err := net.SplitHostPort(ktdAddr); err != nil {
			ktdAddr = net.JoinHostPort(ktdAddr, fmt.Sprint(protocol.DefaultKtdPort))
		}
	}
	bootstrapTok := active.BootstrapToken
	if bootstrapTok == "" {
		bootstrapTok = prep.BootstrapToken
	}
	if ktdAddr == "" || bootstrapTok == "" || (prep.BootstrapToken != "" && prep.BootstrapToken != bootstrapTok) {
		return nil, status.Error(codes.FailedPrecondition, "guest checkpoint credentials are missing or differ from the execution")
	}

	// A canceled CRI request may have reached the guest. Keep cleanup bounded
	// and hold releaseMu until it finishes so the endpoint still belongs to us.
	thaw := func() error {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		return s.cfg.KtdClient.Thaw(cleanupCtx, ktdAddr, bootstrapTok)
	}
	thawOnFailure := true
	defer func() {
		if retErr != nil && thawOnFailure && active.StagedCheckpoint == nil {
			if err := thaw(); err != nil {
				retErr = errors.Join(retErr, fmt.Errorf("thaw after failed checkpoint: %w", err))
			}
		}
	}()
	frozen, err := s.cfg.KtdClient.Freeze(ctx, ktdAddr, bootstrapTok, protocol.FreezeRequest{
		Reason:              string(prep.Kind),
		DrainExternalTCP:    true,
		SyncFilesystems:     true,
		WaitInFlightTimeout: 3000,
	})
	if err != nil {
		return nil, fmt.Errorf("ktd pre-checkpoint freeze: %w", err)
	}
	if !frozen.Frozen || !frozen.Synced {
		return nil, errors.New("guest did not confirm checkpoint freeze and filesystem sync")
	}

	captureCtx, captureSpan := telemetry.StartSpan(ctx, "kontinued", "hydrator.driver_checkpoint", attribute.String(telemetry.AttrSnapshotID, prep.TargetSnapshotID))
	captureErr := s.cfg.Driver.CheckpointSandboxContainer(captureCtx, req.ContainerID, raw.Path())
	telemetry.EndSpan(captureSpan, captureErr)
	if captureErr != nil {
		return nil, fmt.Errorf("driver checkpoint container: %w", captureErr)
	}
	if prep.Kind != protocol.SnapshotKindSessionSuspend {
		if err := thaw(); err != nil {
			return nil, fmt.Errorf("resume guest after checkpoint capture: %w", err)
		}
		thawOnFailure = false
	}

	// Step 3: 2MiB Blake3 chunking + incremental diff against ParentSnapshotID + Kubelet tar descriptor.
	_, _, err = s.cfg.Arena.IngestRawCheckpoint(ctx, arena.IngestOptions{
		SnapshotID:       prep.TargetSnapshotID,
		Kind:             prep.Kind,
		TemplateID:       prep.TemplateID,
		BaseImage:        prep.BaseImage,
		ParentSnapshotID: prep.ParentSnapshotID,
		BootstrapToken:   bootstrapTok,
		RawCheckpointDir: raw.Path(),
		KubeletTarPath:   req.KubeletLocation,
		PinInL1Tmpfs:     prep.Kind == protocol.SnapshotKindGoldenTemplate,
		Fingerprint:      active.Fingerprint,
		BeforePublish: func(manifest *protocol.SnapshotManifest, uri string) error {
			next := active.ownership
			next.StagedCheckpoint = &checkpointReceipt{
				RequestHash: checkpointRequestHash(prep),
				Result: protocol.ExecuteCheckpointResponse{
					Manifest:    *manifest,
					ManifestURI: uri,
					ArenaTier:   arena.TierL2NVMe,
				},
			}
			if err := s.journal.write(next, false); err != nil {
				return err
			}
			active.StagedCheckpoint = next.StagedCheckpoint
			if err := raw.DiscardInput(); err != nil {
				slog.Warn("discard staged raw checkpoint", "snapshot_id", prep.TargetSnapshotID, "error", err)
			}
			return nil
		},
	})
	if err != nil {
		retErr = err
		return nil, err
	}

	saved, err = s.commitCheckpoint(active)
	if err != nil {
		return nil, err
	}
	return &saved.Result, nil
}

func checkpointRequestHash(req *protocol.PrepareCheckpointRequest) string {
	raw, _ := json.Marshal(req)
	return fmt.Sprintf("%x", sha256.Sum256(raw))
}

func (s *Service) GetLatestSnapshotResult(ctx context.Context, req *protocol.GetLatestSnapshotResultRequest) (*protocol.GetLatestSnapshotResultResponse, error) {
	if req.Expected != nil && req.Expected.TargetSnapshotID != req.SnapshotID {
		return nil, store.ErrStaleExecutionFence
	}
	s.mu.Lock()
	res := s.results[req.SnapshotID]
	s.mu.Unlock()
	if res == nil && req.Expected != nil {
		var err error
		res, err = s.recoverCheckpointResult(ctx, req.Expected)
		if err != nil {
			return nil, err
		}
	}
	if res == nil {
		return &protocol.GetLatestSnapshotResultResponse{Found: false}, nil
	}
	if req.Expected != nil && checkpointRequestHash(req.Expected) != res.RequestHash {
		return nil, store.ErrStaleExecutionFence
	}
	return &protocol.GetLatestSnapshotResultResponse{
		Found:       true,
		Manifest:    res.Result.Manifest,
		ManifestURI: res.Result.ManifestURI,
	}, nil
}
