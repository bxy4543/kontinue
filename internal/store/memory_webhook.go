package store

import (
	"context"
	"slices"
	"strings"
	"time"
)

func cloneWebhook(in WebhookRecord) WebhookRecord {
	in.Events = slices.Clone(in.Events)
	return in
}

func (m *MemoryMetadataStore) CreateWebhook(_ context.Context, webhook *WebhookRecord) error {
	if webhook.TenantID == "" {
		return ErrMissingTenant
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.webhooks[webhook.WebhookID]; exists {
		return ErrTransitionLocked
	}
	now := time.Now().UTC()
	if webhook.CreatedAt.IsZero() {
		webhook.CreatedAt = now
	}
	webhook.UpdatedAt = now
	m.webhooks[webhook.WebhookID] = cloneWebhook(*webhook)
	return nil
}

func (m *MemoryMetadataStore) GetWebhook(_ context.Context, webhookID string) (*WebhookRecord, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	webhook, ok := m.webhooks[webhookID]
	if !ok {
		return nil, ErrNotFound
	}
	cp := cloneWebhook(webhook)
	return &cp, nil
}

func (m *MemoryMetadataStore) ListWebhooks(_ context.Context) ([]WebhookRecord, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]WebhookRecord, 0, len(m.webhooks))
	for _, webhook := range m.webhooks {
		out = append(out, cloneWebhook(webhook))
	}
	slices.SortFunc(out, func(a, b WebhookRecord) int {
		return strings.Compare(a.WebhookID, b.WebhookID)
	})
	return out, nil
}

func (m *MemoryMetadataStore) DeleteWebhook(_ context.Context, webhookID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.webhooks[webhookID]; !exists {
		return ErrNotFound
	}
	delete(m.webhooks, webhookID)
	for key := range m.deliveries {
		if key[0] == webhookID {
			delete(m.deliveries, key)
		}
	}
	return nil
}
