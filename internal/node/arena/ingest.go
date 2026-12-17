package arena

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"

	"github.com/kontinue-sh/kontinue/internal/capturework"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/storage"
	"github.com/kontinue-sh/kontinue/pkg/telemetry"
	"go.opentelemetry.io/otel/attribute"
)

type IngestOptions struct {
	BeforePublish    func(*protocol.SnapshotManifest, string) error
	SnapshotID       string
	Kind             protocol.SnapshotKind
	TemplateID       string
	BaseImage        string
	ParentSnapshotID string
	BootstrapToken   string
	RawCheckpointDir string
	FilesystemOnly   bool // Explicitly import a rootfs layer without a gVisor memory capture.
	KubeletTarPath   string
	PinInL1Tmpfs     bool
	Fingerprint      protocol.CompatibilityFingerprint
}

// IngestRawCheckpoint chunks a newly captured gVisor checkpoint directory via Rust kontinue-arena-helper
// (or built-in Blake3 chunker), deduplicates against ParentSnapshotID, stages Kubelet's descriptor tar,
// optionally pins Golden Templates in L1 tmpfs, and uploads dirty chunks to RemoteStore.
func (m *Manager) IngestRawCheckpoint(ctx context.Context, opts IngestOptions) (_ *protocol.SnapshotManifest, _ string, retErr error) {
	defer m.captureGC.protect()()
	ctx, span := telemetry.StartSpan(ctx, "kontinue-arena", "arena.ingest_checkpoint",
		attribute.String(telemetry.AttrSnapshotID, opts.SnapshotID),
		attribute.String("parent.snapshot_id", opts.ParentSnapshotID),
	)
	defer func() { telemetry.EndSpan(span, retErr) }()

	if !protocol.ValidSnapshotID(opts.SnapshotID) || (opts.ParentSnapshotID != "" && !protocol.ValidSnapshotID(opts.ParentSnapshotID)) {
		return nil, "", fmt.Errorf("invalid snapshot or parent ID")
	}

	m.reclaimForCapture(ctx, opts.RawCheckpointDir)
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	var parentManifest *protocol.SnapshotManifest
	if opts.ParentSnapshotID != "" {
		// The current capture contains every page. An unavailable parent
		// disables deduplication without changing the recorded lineage.
		parentManifest, _ = m.ResolveManifest(ctx, opts.ParentSnapshotID)
	}
	fpJSON, err := json.Marshal(opts.Fingerprint)
	if err != nil {
		return nil, "", err
	}
	outManifestPath := filepath.Join(m.cfg.L2CASDir, storage.ArtifactKey(opts.SnapshotID, protocol.ManifestFileName))
	var manifest *protocol.SnapshotManifest

	if m.cfg.RustArenaHelper != "" {
		if _, err := os.Stat(m.cfg.RustArenaHelper); err == nil {
			drafts, err := os.MkdirTemp(m.cfg.L2CASDir, ".chunk-diff-")
			if err != nil {
				return nil, "", err
			}
			defer os.RemoveAll(drafts)
			draftPath := filepath.Join(drafts, protocol.ManifestFileName)
			args := []string{
				"chunk-diff",
				"--snapshot-id", opts.SnapshotID,
				"--kind", string(opts.Kind),
				"--template-id", opts.TemplateID,
				"--base-image", opts.BaseImage,
				"--origin-node", m.cfg.NodeID,
				"--origin-peer", m.cfg.P2PAddr,
				"--parent-snapshot-id", opts.ParentSnapshotID,
				"--input-dir", opts.RawCheckpointDir,
				"--cas-dir", m.cfg.L2CASDir,
				"--output-manifest", draftPath,
				"--fingerprint-json", string(fpJSON),
			}
			if parentManifest != nil {
				parentPath := filepath.Join(drafts, "parent.json")
				parent := *parentManifest
				parent.BootstrapToken = ""
				raw, err := json.Marshal(&parent)
				if err != nil {
					return nil, "", err
				}
				if err := writeAtomicFile(parentPath, raw); err != nil {
					return nil, "", err
				}
				args = append(args, "--parent-manifest", parentPath)
			}
			cmd := exec.CommandContext(ctx, m.cfg.RustArenaHelper, args...)
			capturework.Inherit(ctx, cmd)
			cmd.Env = telemetry.InjectEnv(ctx, os.Environ())
			if out, runErr := cmd.CombinedOutput(); runErr != nil {
				retErr = fmt.Errorf("kontinue-arena-helper chunk-diff failed: %w (%s)", runErr, string(out))
				return nil, "", retErr
			}
			raw, err := os.ReadFile(draftPath)
			if err != nil {
				retErr = err
				return nil, "", err
			}
			manifest = new(protocol.SnapshotManifest)
			if err := json.Unmarshal(raw, manifest); err != nil {
				retErr = err
				return nil, "", err
			}
		}
	}

	if manifest == nil {
		var err error
		manifest, err = m.chunkAndDiffGo(ctx, opts, parentManifest)
		if err != nil {
			retErr = err
			return nil, "", err
		}
	}

	capturedFP, err := json.Marshal(manifest.Fingerprint)
	if err != nil {
		return nil, "", err
	}
	if manifest.SnapshotID != opts.SnapshotID || manifest.IncludeMemory == opts.FilesystemOnly ||
		manifest.Kind != opts.Kind || manifest.ParentSnapshotID != opts.ParentSnapshotID ||
		manifest.TemplateID != opts.TemplateID || manifest.BaseImage != opts.BaseImage ||
		manifest.OriginNodeID != m.cfg.NodeID || manifest.OriginPeerAddr != m.cfg.P2PAddr ||
		!bytes.Equal(capturedFP, fpJSON) {
		return nil, "", fmt.Errorf("checkpoint provenance or restore mode differs from the request for %s", opts.SnapshotID)
	}
	// The chunker needs page data and provenance. The guest credential is
	// attached by the node and never sent through the helper command line.
	manifest.BootstrapToken = opts.BootstrapToken
	if err := manifest.ValidateCheckpoint(); err != nil {
		retErr = err
		return nil, "", err
	}
	// The journal may authorize replay immediately after BeforePublish returns.
	// Make every referenced local object recoverable before crossing that boundary.
	if err := m.confirmStagedCheckpoint(ctx, manifest); err != nil {
		return nil, "", err
	}
	manifestURI := m.checkpointManifestURI(opts.SnapshotID)
	if opts.BeforePublish != nil {
		if err := opts.BeforePublish(manifest, manifestURI); err != nil {
			retErr = err
			return nil, "", err
		}
	}
	if err := m.publishCheckpointManifest(ctx, manifest); err != nil {
		retErr = err
		return nil, "", err
	}

	span.SetAttributes(
		attribute.Int("dirty_chunks_count", int(manifest.DirtyChunkCount)),
		attribute.Int("reused_chunks_count", int(manifest.ReusedChunkCount)),
		attribute.Int64(telemetry.AttrBytes, manifest.DirtyMemoryBytes),
	)

	if opts.KubeletTarPath != "" {
		if err := writeKubeletCheckpointTar(opts.KubeletTarPath, manifest, manifestURI, outManifestPath); err != nil {
			retErr = err
			return nil, "", err
		}
	}

	if opts.PinInL1Tmpfs || opts.Kind == protocol.SnapshotKindGoldenTemplate {
		_, _ = m.PrewarmToL1Tmpfs(ctx, manifest)
	}

	return manifest, manifestURI, nil
}

func (m *Manager) uploadSnapshotToRemote(ctx context.Context, mf *protocol.SnapshotManifest) (uri string, err error) {
	ctx, span := telemetry.StartSpan(ctx, "kontinue-arena", "arena.upload_snapshot", attribute.String(telemetry.AttrSnapshotID, mf.SnapshotID))
	defer func() { telemetry.EndSpan(span, err) }()
	if err := forEachCheckpointBlob(ctx, mf, func(ctx context.Context, blob checkpointBlob) error {
		if blob.reused {
			return m.ensureRemoteCheckpointBlob(ctx, blob)
		}
		return m.uploadCheckpointBlob(ctx, blob)
	}); err != nil {
		return "", err
	}
	return m.cfg.RemoteStore.PutManifest(ctx, mf.SnapshotID, mf)
}
