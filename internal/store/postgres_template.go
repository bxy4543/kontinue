package store

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type templateDetails struct {
	Version   int                   `json:"version"`
	Tags      map[string]string     `json:"tags,omitempty"`
	History   []TemplateBuildRecord `json:"history,omitempty"`
	BuildLogs []string              `json:"buildLogs,omitempty"`
}

func marshalTemplateDetails(tpl *TemplateRecord) []byte {
	raw, _ := json.Marshal(templateDetails{
		Version:   tpl.Version,
		Tags:      tpl.Tags,
		History:   tpl.History,
		BuildLogs: tpl.BuildLogs,
	})
	return raw
}

func unmarshalTemplateDetails(raw []byte, tpl *TemplateRecord) error {
	if len(raw) == 0 {
		return nil
	}
	var details templateDetails
	if err := json.Unmarshal(raw, &details); err != nil {
		return err
	}
	tpl.Version = details.Version
	if tpl.Version == 0 {
		tpl.Version = 1
	}
	tpl.Tags = details.Tags
	tpl.History = details.History
	tpl.BuildLogs = details.BuildLogs
	return nil
}

func (s *PostgresMetadataStore) CreateTemplate(ctx context.Context, tpl *TemplateRecord) error {
	if tpl.TenantID == "" {
		return ErrMissingTenant
	}
	now := time.Now().UTC().Truncate(time.Microsecond)
	if tpl.CreatedAt.IsZero() {
		tpl.CreatedAt = now
	}
	if tpl.Version == 0 {
		tpl.Version = 1
	}
	tpl.UpdatedAt = now
	_, err := s.pool.Exec(ctx, `
		INSERT INTO kt_templates (`+templateColumns+`) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)`,
		tpl.TemplateID, tpl.Name, tpl.BaseImage, tpl.WarmupScript, tpl.Tier, tpl.PinInL1Tmpfs,
		tpl.Phase, tpl.GoldenSnapshotID, tpl.StatusMessage, tpl.CreatedAt, tpl.UpdatedAt, tpl.Build, tpl.TenantID, marshalTemplateDetails(tpl),
	)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" {
		return ErrTransitionLocked
	}
	return err
}

func (s *PostgresMetadataStore) GetTemplate(ctx context.Context, templateID string) (*TemplateRecord, error) {
	return postgresSandboxSources{s.pool}.GetTemplate(ctx, templateID)
}

const templateColumns = `template_id, name, base_image, warmup_script, tier, pin_in_l1_tmpfs,
 phase, golden_snapshot_id, status_message, created_at, updated_at, build, tenant_id, details`

func scanTemplate(row pgx.Row) (TemplateRecord, error) {
	var t TemplateRecord
	var details []byte
	if err := row.Scan(&t.TemplateID, &t.Name, &t.BaseImage, &t.WarmupScript, &t.Tier, &t.PinInL1Tmpfs,
		&t.Phase, &t.GoldenSnapshotID, &t.StatusMessage, &t.CreatedAt, &t.UpdatedAt, &t.Build, &t.TenantID, &details); err != nil {
		return TemplateRecord{}, err
	}
	if err := unmarshalTemplateDetails(details, &t); err != nil {
		return TemplateRecord{}, err
	}
	return t, nil
}

func (s postgresSandboxSources) GetTemplate(ctx context.Context, templateID string) (*TemplateRecord, error) {
	t, err := scanTemplate(s.db.QueryRow(ctx, `SELECT `+templateColumns+` FROM kt_templates WHERE template_id=$1`, templateID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &t, nil
}

func (s *PostgresMetadataStore) SaveTemplateBuild(ctx context.Context, t *TemplateRecord) error {
	t.UpdatedAt = time.Now().UTC().Truncate(time.Microsecond)
	tag, err := s.pool.Exec(ctx, `UPDATE kt_templates SET phase=$2,golden_snapshot_id=$3,status_message=$4,build=$5,details=$6,updated_at=$7 WHERE template_id=$1`, t.TemplateID, t.Phase, t.GoldenSnapshotID, t.StatusMessage, t.Build, marshalTemplateDetails(t), t.UpdatedAt)
	if err == nil && tag.RowsAffected() != 1 {
		return ErrNotFound
	}
	return err
}

func (s *PostgresMetadataStore) UpdateTemplate(ctx context.Context, t *TemplateRecord, event WebhookBuilder) error {
	t.UpdatedAt = time.Now().UTC().Truncate(time.Microsecond)
	return s.writeAndEnqueue(ctx, t.TenantID, func(db sqlExecutor) error {
		tag, err := db.Exec(ctx, `
		UPDATE kt_templates SET name=$2,base_image=$3,warmup_script=$4,tier=$5,pin_in_l1_tmpfs=$6,
		phase=$7,golden_snapshot_id=$8,status_message=$9,build=$10,details=$11,updated_at=$12
		WHERE template_id=$1 AND tenant_id=$13`,
			t.TemplateID, t.Name, t.BaseImage, t.WarmupScript, t.Tier, t.PinInL1Tmpfs,
			t.Phase, t.GoldenSnapshotID, t.StatusMessage, t.Build, marshalTemplateDetails(t), t.UpdatedAt, t.TenantID)
		if err == nil && tag.RowsAffected() != 1 {
			return ErrNotFound
		}
		return err
	}, event)
}

func (s *PostgresMetadataStore) DeleteTemplate(ctx context.Context, templateID string) error {
	event, err := NewWebhookEvent("template.deleted", map[string]string{"templateId": templateID})
	if err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var owner string
		err := tx.QueryRow(ctx, `DELETE FROM kt_templates WHERE template_id=$1 RETURNING tenant_id`, templateID).Scan(&owner)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		_, err = enqueueWebhook(ctx, tx, owner, event)
		return err
	})
}

func (s *PostgresMetadataStore) ListPendingTemplateIDs(ctx context.Context) ([]string, error) {
	rows, err := s.pool.Query(ctx, `SELECT template_id FROM kt_templates WHERE build IS NOT NULL`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

func (s *PostgresMetadataStore) ListTemplates(ctx context.Context) ([]TemplateRecord, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+templateColumns+` FROM kt_templates ORDER BY created_at DESC`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (TemplateRecord, error) { return scanTemplate(row) })
}
