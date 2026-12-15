package store

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

// Both the ordinary metadata pool and a creation transaction can read sources.
type postgresSandboxSources struct {
	db interface {
		QueryRow(context.Context, string, ...any) pgx.Row
	}
}

// Keep the GC read lock, source queries and reference insert on one connection.
// A collector waiting for an exclusive lock observes the committed reference.
func (s *PostgresMetadataStore) CreateSandboxFromSnapshot(ctx context.Context, build SandboxIntentBuilder) error {
	return pgx.BeginFunc(ctx, s.snapshotLocks, func(tx pgx.Tx) error {
		if err := lockSnapshotSet(ctx, tx, false); err != nil {
			return err
		}
		sb, err := build(postgresSandboxSources{tx})
		if err != nil {
			return err
		}
		if err := lockOwnedVolumes(ctx, tx, sb.TenantID, sb.volumeIDs()); err != nil {
			return err
		}
		return insertSandbox(ctx, tx, sb)
	})
}

func (s *PostgresMetadataStore) CreateSandbox(ctx context.Context, sbx *SandboxRecord) error {
	return s.writeWithVolumes(ctx, sbx, insertSandbox, nil)
}

type sqlExecutor interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}

func insertSandbox(ctx context.Context, db sqlExecutor, sbx *SandboxRecord) error {
	if sbx.TenantID == "" {
		return ErrMissingTenant
	}
	now := time.Now().UTC()
	if sbx.CreatedAt.IsZero() {
		sbx.CreatedAt = now
	}
	sbx.UpdatedAt = now
	raw, err := json.Marshal(sbx)
	if err != nil {
		return err
	}
	_, err = db.Exec(ctx, `
		INSERT INTO kt_sandboxes (sandbox_id, payload_json, state, active_snapshot_id, updated_at)
		VALUES ($1, $2, $3, $4, $5)`,
		sbx.SandboxID, raw, string(sbx.State), sbx.ActiveSnapshotID, sbx.UpdatedAt,
	)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" {
		return ErrSandboxExists
	}
	return err
}

func (s *PostgresMetadataStore) GetSandbox(ctx context.Context, sandboxID string) (*SandboxRecord, error) {
	var raw []byte
	err := s.pool.QueryRow(ctx, `SELECT payload_json FROM kt_sandboxes WHERE sandbox_id = $1`, sandboxID).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	var sbx SandboxRecord
	if err := json.Unmarshal(raw, &sbx); err != nil {
		return nil, err
	}
	return &sbx, nil
}

func (s *PostgresMetadataStore) ListSandboxes(ctx context.Context) ([]SandboxRecord, error) {
	rows, err := s.pool.Query(ctx, `SELECT payload_json FROM kt_sandboxes ORDER BY updated_at DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []SandboxRecord
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var sandbox SandboxRecord
		if err := json.Unmarshal(raw, &sandbox); err != nil {
			return nil, err
		}
		out = append(out, sandbox)
	}
	return out, rows.Err()
}

func (s *PostgresMetadataStore) SaveSandbox(ctx context.Context, sbx *SandboxRecord) error {
	return s.SaveSandboxWithEvent(ctx, sbx, nil)
}

func (s *PostgresMetadataStore) SaveSandboxWithEvent(ctx context.Context, sbx *SandboxRecord, event WebhookBuilder) error {
	return s.writeWithVolumes(ctx, sbx, updateSandbox, event)
}

func updateSandbox(ctx context.Context, db sqlExecutor, sbx *SandboxRecord) error {
	if sbx.TenantID == "" {
		return ErrMissingTenant
	}
	sbx.UpdatedAt = time.Now().UTC()
	raw, err := json.Marshal(sbx)
	if err != nil {
		return err
	}
	tag, err := db.Exec(ctx, `
		UPDATE kt_sandboxes
		SET payload_json = $2, state = $3, active_snapshot_id = $4, updated_at = $5
		WHERE sandbox_id = $1`,
		sbx.SandboxID, raw, string(sbx.State), sbx.ActiveSnapshotID, sbx.UpdatedAt,
	)
	if err == nil && tag.RowsAffected() != 1 {
		return ErrNotFound
	}
	return err
}

func (s *PostgresMetadataStore) GetForkReceipt(ctx context.Context, sourceID, requestKey string) (*ForkReceipt, error) {
	var raw []byte
	err := s.pool.QueryRow(ctx, `SELECT receipt FROM kt_fork_receipts WHERE source_id=$1 AND request_key=$2`, sourceID, requestKey).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	var receipt ForkReceipt
	if err = json.Unmarshal(raw, &receipt); err != nil {
		return nil, err
	}
	return &receipt, nil
}

func (s *PostgresMetadataStore) CommitFork(ctx context.Context, source *SandboxRecord, children []*SandboxRecord) error {
	fork := source.PendingFork
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		for _, child := range children {
			if err := lockOwnedVolumes(ctx, tx, child.TenantID, child.volumeIDs()); err != nil {
				return err
			}
			if err := insertSandbox(ctx, tx, child); err != nil {
				return err
			}
		}
		intent := forkEventIntent(source, children)
		if _, err := tx.Exec(ctx, `INSERT INTO kt_fork_events(operation_id,tenant_id,child_ids) VALUES ($1,$2,$3)`, intent.OperationID, intent.TenantID, intent.ChildIDs); err != nil {
			return err
		}
		if fork.RequestKey != "" {
			raw, err := json.Marshal(fork.ForkReceipt)
			if err != nil {
				return err
			}
			if _, err = tx.Exec(ctx, `INSERT INTO kt_fork_receipts VALUES ($1,$2,$3)`, source.SandboxID, fork.RequestKey, raw); err != nil {
				return err
			}
		}
		if _, err := tx.Exec(ctx, `UPDATE kt_snapshots SET superseded=TRUE WHERE snapshot_id=$1 AND kind=$2`, fork.SnapshotID, string(protocol.SnapshotKindLiveFork)); err != nil {
			return err
		}
		updated := *source
		updated.PendingFork = nil
		return updateSandbox(ctx, tx, &updated)
	})
}

// NodeActivating reads the placement committed before the worker RPC. The
// replenishment leader may be on a different replica from the request.
func (s *PostgresMetadataStore) NodeActivating(ctx context.Context, nodeID string) (bool, error) {
	var active bool
	err := s.pool.QueryRow(ctx, `SELECT EXISTS (
  SELECT 1 FROM kt_sandboxes WHERE state IN ($2, $3) AND payload_json->'pendingPlacement'->'slot'->>'nodeId' = $1
 ) OR EXISTS (
  SELECT 1 FROM kt_templates WHERE build IS NOT NULL AND phase='Starting' AND build->'slot'->>'nodeId' = $1
 )`, nodeID, SandboxStateCreating, SandboxStateResuming).Scan(&active)
	return active, err
}

func (s *PostgresMetadataStore) ListSandboxesToSweep(ctx context.Context) ([]SandboxRecord, error) {
	rows, err := s.pool.Query(ctx, `SELECT payload_json FROM kt_sandboxes WHERE state IN ($1,$2,$4,$5,$6) OR (state=$3 AND (coalesce(payload_json->>'currentSlotId','') <> '' OR payload_json ? 'pendingFork')) OR (state=$7 AND (coalesce(payload_json->>'currentSlotId','') <> '' OR payload_json ? 'pendingPlacement' OR payload_json ? 'pendingSnapshotId' OR payload_json ? 'pendingFork'))`, string(SandboxStateRunning), string(SandboxStateSuspending), string(SandboxStateSuspended), string(SandboxStateCreating), string(SandboxStateResuming), string(SandboxStateDeleting), string(SandboxStateFailed))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []SandboxRecord
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var sbx SandboxRecord
		if err := json.Unmarshal(raw, &sbx); err == nil {
			out = append(out, sbx)
		}
	}
	return out, rows.Err()
}

const deleteSandboxSQL = `WITH deleted AS (
		DELETE FROM kt_sandboxes WHERE sandbox_id=$1 RETURNING sandbox_id, payload_json->>'tenantId' AS owner
	) INSERT INTO kt_sandbox_delete_receipts (sandbox_id, tenant_id, expires_at)
	SELECT sandbox_id, owner, now() + $2 * interval '1 second' FROM deleted
	ON CONFLICT (sandbox_id, tenant_id) DO UPDATE SET expires_at = EXCLUDED.expires_at`

func (s *PostgresMetadataStore) DeleteSandbox(ctx context.Context, sandboxID string) error {
	_, err := s.pool.Exec(ctx, deleteSandboxSQL, sandboxID, int64(SandboxDeleteReceiptTTL/time.Second))
	return err
}

func (s *PostgresMetadataStore) DeleteSandboxWithEvent(ctx context.Context, id string, event WebhookEvent) (bool, error) {
	var queued bool
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var tenant string
		err := tx.QueryRow(ctx, deleteSandboxSQL+" RETURNING tenant_id", id, int64(SandboxDeleteReceiptTTL/time.Second)).Scan(&tenant)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		queued, err = enqueueWebhook(ctx, tx, tenant, event)
		return err
	})
	return queued && err == nil, err
}

func (s *PostgresMetadataStore) HasSandboxDeleteReceipt(ctx context.Context, id, tenant string) (bool, error) {
	var found bool
	err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM kt_sandbox_delete_receipts
		WHERE sandbox_id=$1 AND tenant_id=$2 AND expires_at > now())`, id, tenant).Scan(&found)
	return found, err
}

func (s *PostgresMetadataStore) PruneSandboxDeleteReceipts(ctx context.Context) error {
	_, err := s.pool.Exec(ctx, `DELETE FROM kt_sandbox_delete_receipts WHERE expires_at <= now()`)
	return err
}
