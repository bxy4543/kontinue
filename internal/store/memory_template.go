package store

import (
	"context"
	"maps"
	"slices"
	"time"
)

func (m *MemoryMetadataStore) CreateTemplate(_ context.Context, tpl *TemplateRecord) error {
	if tpl.TenantID == "" {
		return ErrMissingTenant
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now().UTC().Truncate(time.Microsecond)
	if tpl.CreatedAt.IsZero() {
		tpl.CreatedAt = now
	}
	if tpl.Version == 0 {
		tpl.Version = 1
	}
	tpl.UpdatedAt = now
	if _, ok := m.templates[tpl.TemplateID]; ok {
		return ErrTransitionLocked
	}
	m.templates[tpl.TemplateID] = cloneTemplate(*tpl)
	return nil
}

func (m *MemoryMetadataStore) GetTemplate(_ context.Context, templateID string) (*TemplateRecord, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	t, ok := m.templates[templateID]
	if !ok {
		return nil, ErrNotFound
	}
	cp := cloneTemplate(t)
	return &cp, nil
}

func cloneTemplate(t TemplateRecord) TemplateRecord {
	if t.Build != nil {
		b := *t.Build
		t.Build = &b
	}
	t.Tags = maps.Clone(t.Tags)
	t.History = slices.Clone(t.History)
	for i := range t.History {
		t.History[i].Logs = slices.Clone(t.History[i].Logs)
	}
	t.BuildLogs = slices.Clone(t.BuildLogs)
	return t
}

func (m *MemoryMetadataStore) SaveTemplateBuild(ctx context.Context, t *TemplateRecord) error {
	return m.UpdateTemplate(ctx, t, nil)
}

func (m *MemoryMetadataStore) UpdateTemplate(_ context.Context, t *TemplateRecord, event WebhookBuilder) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	current, ok := m.templates[t.TemplateID]
	if !ok || current.TenantID != t.TenantID {
		return ErrNotFound
	}
	t.UpdatedAt = time.Now().UTC().Truncate(time.Microsecond)
	if err := m.buildWebhookLocked(current.TenantID, event); err != nil {
		return err
	}
	m.templates[t.TemplateID] = cloneTemplate(*t)
	return nil
}

func (m *MemoryMetadataStore) DeleteTemplate(_ context.Context, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	current, ok := m.templates[id]
	if !ok {
		return ErrNotFound
	}
	event, err := NewWebhookEvent("template.deleted", map[string]string{"templateId": id})
	if err != nil {
		return err
	}
	delete(m.templates, id)
	m.enqueueWebhookLocked(current.TenantID, event)
	return nil
}

func (m *MemoryMetadataStore) ListPendingTemplateIDs(_ context.Context) ([]string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var ids []string
	for _, t := range m.templates {
		if t.Build != nil {
			ids = append(ids, t.TemplateID)
		}
	}
	return ids, nil
}

func (m *MemoryMetadataStore) ListTemplates(_ context.Context) ([]TemplateRecord, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]TemplateRecord, 0, len(m.templates))
	for _, v := range m.templates {
		out = append(out, cloneTemplate(v))
	}
	return out, nil
}
