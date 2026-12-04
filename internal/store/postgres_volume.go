package store

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func (s *PostgresMetadataStore) CreateVolume(ctx context.Context, volume *VolumeRecord) error {
	event, err := volume.prepareCreation()
	if err != nil {
		return err
	}
	raw, err := json.Marshal(volume)
	if err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `INSERT INTO kt_volumes (volume_id, tenant_id, payload_json, updated_at, storage_id) VALUES ($1,$2,$3,$4,$5)`, volume.VolumeID, volume.TenantID, raw, volume.UpdatedAt, volume.StorageID)
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return ErrVolumeExists
		}
		if err != nil {
			return err
		}
		_, err = enqueueWebhook(ctx, tx, ownerID(volume.TenantID), event)
		return err
	})
}

func (s *PostgresMetadataStore) GetVolume(ctx context.Context, volumeID string) (*VolumeRecord, error) {
	var raw []byte
	var owner, storageID string
	err := s.pool.QueryRow(ctx, `SELECT tenant_id, payload_json, storage_id FROM kt_volumes WHERE volume_id=$1`, volumeID).Scan(&owner, &raw, &storageID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	var volume VolumeRecord
	if err := json.Unmarshal(raw, &volume); err != nil {
		return nil, err
	}
	volume.TenantID, volume.StorageID = owner, storageID
	return &volume, nil
}

func (s *PostgresMetadataStore) ListVolumes(ctx context.Context) ([]VolumeRecord, error) {
	rows, err := s.pool.Query(ctx, `SELECT tenant_id, payload_json, storage_id FROM kt_volumes ORDER BY updated_at DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []VolumeRecord
	for rows.Next() {
		var raw []byte
		var owner, storageID string
		if err := rows.Scan(&owner, &raw, &storageID); err != nil {
			return nil, err
		}
		var volume VolumeRecord
		if err := json.Unmarshal(raw, &volume); err != nil {
			return nil, err
		}
		volume.TenantID, volume.StorageID = owner, storageID
		out = append(out, volume)
	}
	return out, rows.Err()
}

func (s *PostgresMetadataStore) DeleteVolume(ctx context.Context, v *VolumeRecord) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		// Match the observed generation so delayed deletes cannot remove a replacement.
		var id string
		err := tx.QueryRow(ctx, `SELECT volume_id FROM kt_volumes
			WHERE volume_id=$1 AND tenant_id=$2 AND storage_id=$3 FOR UPDATE`, v.VolumeID, v.TenantID, v.StorageID).Scan(&id)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		var attached bool
		err = tx.QueryRow(ctx, `WITH mounts AS (SELECT jsonb_build_array(jsonb_build_object('volumeId', $1::text)) AS ref)
			SELECT EXISTS (SELECT 1 FROM kt_sandboxes, mounts WHERE state <> $2 AND (
				payload_json->'volumes' @> ref OR payload_json->'pendingFork'->'children' @> jsonb_build_array(jsonb_build_object('volumes', ref))
			))`, id, string(SandboxStateTerminated)).Scan(&attached)
		if err != nil {
			return err
		}
		if attached {
			return ErrTransitionLocked
		}
		if _, err := tx.Exec(ctx, `DELETE FROM kt_volumes WHERE volume_id=$1`, id); err != nil {
			return err
		}
		event, err := v.deletionEvent()
		if err != nil {
			return err
		}
		_, err = enqueueWebhook(ctx, tx, ownerID(v.TenantID), event)
		return err
	})
}
