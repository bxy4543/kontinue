package apiserver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/telemetry"
	"go.opentelemetry.io/otel/attribute"
)

// CreateSandbox persists an execution and activates its assigned Carrier.
func (s *Server) CreateSandbox(ctx context.Context, req CreateSandboxRequest) (_ *store.SandboxRecord, retErr error) {
	var createKey, requestHash string
	if req.RequestKey != "" {
		createKey = createKeyDigest(ctx, req.RequestKey)
		raw, err := json.Marshal(req)
		if err != nil {
			return nil, err
		}
		requestHash = protocol.AccessDigest(string(raw))
		if req.SandboxID == "" {
			req.SandboxID = "sbx-" + createKey[:24]
		}
	}
	if req.SandboxID == "" {
		req.SandboxID = "sbx-" + randHex(6)
	}
	ctx, span := telemetry.StartSpan(ctx, "kontinue-apiserver", "apiserver.create_sandbox",
		attribute.String(telemetry.AttrSandboxID, req.SandboxID),
		attribute.String(telemetry.AttrTemplateID, req.TemplateID),
	)
	defer func() { telemetry.EndSpan(span, retErr) }()

	// The primary key arbitrates simultaneous creates. A retry can arrive
	// after its template has changed or disappeared, so replay the existing
	// intent even if resolving the new request's inputs failed.
	sbx, snapshot, err := s.createSandboxRecord(ctx, req, createKey, requestHash)
	if err != nil {
		if ctx.Err() != nil || (errors.Is(err, store.ErrSandboxExists) && createKey == "") {
			return nil, err
		}
		existing, readErr := s.cfg.Meta.GetSandbox(ctx, req.SandboxID)
		if readErr == nil {
			return s.replayCreate(ctx, existing, createKey, requestHash)
		}
		if !errors.Is(readErr, store.ErrNotFound) {
			return nil, readErr
		}
		return nil, err
	}
	lock := &activationLock{}
	defer lock.close()
	return s.advanceWithSnapshot(ctx, sbx, lock, snapshot)
}

func (s *Server) replayCreate(ctx context.Context, observed *store.SandboxRecord, key, hash string) (*store.SandboxRecord, error) {
	if key == "" || observed.CreateKey != key || observed.CreateRequestHash != hash || !visible(ctx, observed.TenantID) {
		return nil, store.ErrSandboxExists
	}
	lock, err := s.lockActivation(ctx, observed.SandboxID)
	if err != nil {
		return nil, err
	}
	defer lock.close()
	sb, err := s.cfg.Meta.GetSandbox(ctx, observed.SandboxID)
	if err != nil {
		return nil, err
	}
	if sb.LifecycleID != observed.LifecycleID || sb.CreateKey != key || sb.CreateRequestHash != hash || !visible(ctx, sb.TenantID) {
		return nil, store.ErrSandboxExists
	}
	if sb.State == store.SandboxStateCreating {
		return s.advanceActivation(ctx, sb, lock)
	}
	return s.replaySandbox(ctx, sb)
}

func (s *Server) createSandboxRecord(ctx context.Context, req CreateSandboxRequest, createKey, requestHash string) (*store.SandboxRecord, *store.SnapshotRecord, error) {
	var sb *store.SandboxRecord
	var snap *store.SnapshotRecord
	build := func(sources store.SandboxSources) (*store.SandboxRecord, error) {
		var err error
		sb, snap, err = buildSandboxIntent(ctx, sources, req, createKey, requestHash)
		return sb, err
	}
	var err error
	if req.SnapshotID != "" || req.TemplateID != "" {
		err = s.cfg.Meta.CreateSandboxFromSnapshot(ctx, build)
	} else if _, err = build(s.cfg.Meta); err == nil {
		err = s.cfg.Meta.CreateSandbox(ctx, sb)
	}
	if err != nil {
		return nil, nil, err
	}
	return sb, snap, nil
}

func buildSandboxIntent(ctx context.Context, sources store.SandboxSources, req CreateSandboxRequest, createKey, requestHash string) (*store.SandboxRecord, *store.SnapshotRecord, error) {
	var snap *store.SnapshotRecord
	var err error
	baseImage := req.BaseImage
	tier := req.Tier
	if req.SnapshotID != "" {
		snap, err = sources.GetSnapshot(ctx, req.SnapshotID)
		if err != nil {
			return nil, nil, err
		}
		if snap.Superseded || !snapshotVisible(ctx, snap) {
			return nil, nil, store.ErrNotFound
		}
		baseImage = snap.BaseImage
	}
	if req.TemplateID != "" {
		tpl, err := visibleTemplate(ctx, sources, req.TemplateID)
		if err != nil {
			return nil, nil, fmt.Errorf("load template %s: %w", req.TemplateID, err)
		}
		if tpl.Phase != "Ready" || tpl.GoldenSnapshotID == "" {
			return nil, nil, store.ErrTransitionLocked
		}
		if snap == nil {
			baseImage = tpl.BaseImage
		}
		if tier == "" {
			tier = tpl.Tier
		}
		if snap == nil && tpl.GoldenSnapshotID != "" {
			snap, err = sources.GetSnapshot(ctx, tpl.GoldenSnapshotID)
			if err != nil {
				return nil, nil, err
			}
			if snap.TemplateID != tpl.TemplateID || !snapshotVisible(ctx, snap) {
				return nil, nil, store.ErrNotFound
			}
		}
	} else if snap != nil {
		req.TemplateID = snap.TemplateID
		if tier == "" {
			tier = snap.CarrierTier
		}

	}
	if tier == "" {
		tier = protocol.DefaultCarrierTier
	}
	for _, mount := range req.Volumes {
		if !mount.Valid() {
			return nil, nil, errInvalidVolumeMount
		}
	}

	var inherited *protocol.EgressPolicy
	var snapID, bootTok string
	if snap != nil {
		inherited = snap.EgressPolicy
		snapID = snap.SnapshotID
		bootTok = snap.BootstrapToken
	}
	if bootTok == "" {
		bootTok = "boot-" + randHex(12)
	}
	policy, err := protocol.RestrictEgress(inherited, req.EgressPolicy)
	if err != nil {
		return nil, nil, err
	}
	executionID := int64(1)
	if snap != nil {
		executionID = snap.SourceExecutionID
		if executionID <= 0 || snap.CarrierTier == "" {
			return nil, nil, fmt.Errorf("incomplete snapshot metadata for %s", snap.SnapshotID)
		}
	}
	sbx := &store.SandboxRecord{
		EgressPolicy:                policy,
		CreateKey:                   createKey,
		CreateRequestHash:           requestHash,
		TenantID:                    tenantID(ctx),
		SandboxID:                   req.SandboxID,
		TemplateID:                  req.TemplateID,
		BaseImage:                   baseImage,
		Tier:                        tier,
		State:                       store.SandboxStateCreating,
		ExecutionID:                 executionID,
		LifecycleID:                 "life-" + randHex(6),
		ActiveSnapshotID:            snapID,
		AccessToken:                 "kt_live_" + randHex(16),
		BootstrapToken:              bootTok,
		EnvVars:                     req.EnvVars,
		IdleTimeoutSeconds:          req.IdleTimeoutSeconds,
		CPUMillis:                   req.CPUMillis,
		MemoryBytes:                 req.MemoryBytes,
		AllowFilesystemOnlyFallback: req.AllowFilesystemOnlyFallback,
		Metadata:                    req.Metadata,
		Volumes:                     req.Volumes,
	}
	return sbx, snap, nil
}
