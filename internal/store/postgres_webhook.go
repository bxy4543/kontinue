package store

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func (s *PostgresMetadataStore) CreateWebhook(ctx context.Context, webhook *WebhookRecord) error {
	if webhook.TenantID == "" {
		return ErrMissingTenant
	}
	now := time.Now().UTC()
	if webhook.CreatedAt.IsZero() {
		webhook.CreatedAt = now
	}
	webhook.UpdatedAt = now
	events, err := json.Marshal(webhook.Events)
	if err != nil {
		return err
	}
	_, err = s.pool.Exec(ctx, `INSERT INTO kt_webhooks (webhook_id, tenant_id, url, events_json, secret, created_at, updated_at) VALUES ($1,$2,$3,$4,$5,$6,$7)`, webhook.WebhookID, webhook.TenantID, webhook.URL, events, webhook.Secret, webhook.CreatedAt, webhook.UpdatedAt)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" {
		return ErrTransitionLocked
	}
	return err
}

func (s *PostgresMetadataStore) GetWebhook(ctx context.Context, webhookID string) (*WebhookRecord, error) {
	var webhook WebhookRecord
	var events []byte
	err := s.pool.QueryRow(ctx, `SELECT webhook_id, tenant_id, url, events_json, secret, created_at, updated_at FROM kt_webhooks WHERE webhook_id=$1`, webhookID).Scan(&webhook.WebhookID, &webhook.TenantID, &webhook.URL, &events, &webhook.Secret, &webhook.CreatedAt, &webhook.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(events, &webhook.Events); err != nil {
		return nil, err
	}
	return &webhook, nil
}

func (s *PostgresMetadataStore) ListWebhooks(ctx context.Context) ([]WebhookRecord, error) {
	rows, err := s.pool.Query(ctx, `SELECT webhook_id, tenant_id, url, events_json, secret, created_at, updated_at FROM kt_webhooks ORDER BY created_at DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []WebhookRecord
	for rows.Next() {
		var webhook WebhookRecord
		var events []byte
		if err := rows.Scan(&webhook.WebhookID, &webhook.TenantID, &webhook.URL, &events, &webhook.Secret, &webhook.CreatedAt, &webhook.UpdatedAt); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(events, &webhook.Events); err != nil {
			return nil, err
		}
		out = append(out, webhook)
	}
	return out, rows.Err()
}

func (s *PostgresMetadataStore) DeleteWebhook(ctx context.Context, webhookID string) error {
	tag, err := s.pool.Exec(ctx, `DELETE FROM kt_webhooks WHERE webhook_id=$1`, webhookID)
	if err == nil && tag.RowsAffected() != 1 {
		return ErrNotFound
	}
	return err
}
