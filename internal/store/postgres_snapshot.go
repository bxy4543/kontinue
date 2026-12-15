package store

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func (s *PostgresMetadataStore) LockSnapshotSet(ctx context.Context, exclusive bool) (func(), error) {
	tx, err := s.snapshotLocks.Begin(ctx)
	if err != nil {
		return nil, err
	}
	release := func() {
		clean, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = tx.Rollback(clean)
	}
	if err := lockSnapshotSet(ctx, tx, exclusive); err != nil {
		release()
		return nil, err
	}
	return release, nil
}

func lockSnapshotSet(ctx context.Context, tx pgx.Tx, exclusive bool) error {
	query := "SELECT pg_advisory_xact_lock_shared($1)"
	if exclusive {
		query = "SELECT pg_advisory_xact_lock($1)"
	}
	_, err := tx.Exec(ctx, query, advisoryKey("snapshot-publications"))
	return err
}

func insertSnapshot(ctx context.Context, db sqlExecutor, snap *SnapshotRecord) error {
	if snap.CreatedAt.IsZero() {
		snap.CreatedAt = time.Now().UTC().Truncate(time.Microsecond)
	}
	if err := snap.validateMetadata(); err != nil {
		return err
	}
	fpRaw, _ := json.Marshal(snap.Fingerprint)
	_, err := db.Exec(ctx, `
		INSERT INTO kt_snapshots (`+snapshotColumns+`) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22)`,
		snap.SnapshotID, snap.TenantID, string(snap.Kind), snap.TemplateID, snap.SourceSandboxID, snap.ParentSnapshotID,
		snap.BaseImage, snap.ManifestURI, snap.OriginNodeID, snap.OriginPeerAddr,
		snap.TotalMemoryBytes, snap.DirtyMemoryBytes, snap.DirtyChunks, snap.ReusedChunks,
		snap.Superseded, snap.BootstrapToken, fpRaw, snap.CreatedAt, snap.EgressPolicy, snap.SourceExecutionID, snap.CarrierTier, snap.ManifestDigest,
	)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" {
		return ErrSnapshotExists
	}
	return err
}

func (s *PostgresMetadataStore) GetSnapshot(ctx context.Context, snapshotID string) (*SnapshotRecord, error) {
	return postgresSandboxSources{s.pool}.GetSnapshot(ctx, snapshotID)
}

const snapshotColumns = `snapshot_id, tenant_id, kind, template_id, source_sandbox_id, parent_snapshot_id,
		       base_image, manifest_uri, origin_node_id, origin_peer_addr,
		       total_memory_bytes, dirty_memory_bytes, dirty_chunks, reused_chunks,
		       superseded, bootstrap_token, fingerprint_json, created_at, egress_policy, source_execution_id, carrier_tier, manifest_digest`

func scanSnapshot(row pgx.Row) (SnapshotRecord, error) {
	var snap SnapshotRecord
	err := row.Scan(
		&snap.SnapshotID, &snap.TenantID, &snap.Kind, &snap.TemplateID, &snap.SourceSandboxID, &snap.ParentSnapshotID,
		&snap.BaseImage, &snap.ManifestURI, &snap.OriginNodeID, &snap.OriginPeerAddr,
		&snap.TotalMemoryBytes, &snap.DirtyMemoryBytes, &snap.DirtyChunks, &snap.ReusedChunks,
		&snap.Superseded, &snap.BootstrapToken, &snap.Fingerprint, &snap.CreatedAt, &snap.EgressPolicy, &snap.SourceExecutionID, &snap.CarrierTier, &snap.ManifestDigest,
	)
	return snap, err
}

func (s postgresSandboxSources) GetSnapshot(ctx context.Context, snapshotID string) (*SnapshotRecord, error) {
	snap, err := scanSnapshot(s.db.QueryRow(ctx, `SELECT `+snapshotColumns+` FROM kt_snapshots WHERE snapshot_id=$1`, snapshotID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &snap, nil
}

func (s *PostgresMetadataStore) MarkSnapshotSuperseded(ctx context.Context, snapshotID string) error {
	_, err := s.pool.Exec(ctx, `UPDATE kt_snapshots SET superseded = TRUE WHERE snapshot_id = $1`, snapshotID)
	return err
}

func (s *PostgresMetadataStore) ListGCandidateSnapshots(ctx context.Context) ([]SnapshotRecord, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT `+snapshotColumns+` FROM kt_snapshots s
		WHERE s.superseded = TRUE
		  AND NOT EXISTS (SELECT 1 FROM kt_sandboxes b WHERE b.active_snapshot_id = s.snapshot_id)
		  AND NOT EXISTS (SELECT 1 FROM kt_snapshots c WHERE c.parent_snapshot_id = s.snapshot_id)
		  AND NOT EXISTS (SELECT 1 FROM kt_templates t WHERE t.golden_snapshot_id = s.snapshot_id)`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (SnapshotRecord, error) { return scanSnapshot(row) })
}

// API process loss releases its advisory lock while the worker can still be
// uploading. The sandbox intent identifies the capture across that gap.
func (s *PostgresMetadataStore) UnpublishedSnapshot(ctx context.Context) (string, error) {
	var id string
	err := s.pool.QueryRow(ctx, `
        SELECT p.id FROM kt_sandboxes AS b
        CROSS JOIN LATERAL (VALUES (b.payload_json->>'pendingSnapshotId'), (b.payload_json->>'pendingPersistentSnapshotId'),
                                   (b.payload_json->'pendingFork'->>'snapshotId')) AS p(id)
        WHERE p.id <> '' AND NOT EXISTS (SELECT 1 FROM kt_snapshots s WHERE s.snapshot_id=p.id)
        UNION ALL
        SELECT t.build->>'snapshotId' FROM kt_templates AS t
        WHERE t.phase=$1 AND t.build IS NOT NULL
          AND NOT EXISTS (SELECT 1 FROM kt_snapshots s WHERE s.snapshot_id=t.build->>'snapshotId')
        LIMIT 1`, TemplateCapturing).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	return id, err
}

func (s *PostgresMetadataStore) ListAllSnapshots(ctx context.Context) ([]SnapshotRecord, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT `+snapshotColumns+` FROM kt_snapshots`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (SnapshotRecord, error) { return scanSnapshot(row) })
}

func (s *PostgresMetadataStore) DeleteSnapshot(ctx context.Context, snapshotID string) error {
	_, err := s.pool.Exec(ctx, `DELETE FROM kt_snapshots WHERE snapshot_id=$1`, snapshotID)
	return err
}
