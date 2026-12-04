package store

import (
	"context"
	"time"
)

const snapshotLockCapacity = 1 << 30

func (m *MemoryMetadataStore) LockSnapshotSet(ctx context.Context, exclusive bool) (func(), error) {
	weight := int64(1)
	if exclusive {
		weight = snapshotLockCapacity
	}
	if err := m.snapshotLocks.Acquire(ctx, weight); err != nil {
		return nil, err
	}
	return func() { m.snapshotLocks.Release(weight) }, nil
}

func (m *MemoryMetadataStore) insertSnapshotLocked(snap *SnapshotRecord, event WebhookBuilder) error {
	if snap.CreatedAt.IsZero() {
		snap.CreatedAt = time.Now().UTC().Truncate(time.Microsecond)
	}
	if _, exists := m.snapshots[snap.SnapshotID]; exists {
		return ErrSnapshotExists
	}
	if err := snap.validateMetadata(); err != nil {
		return err
	}
	if err := m.buildWebhookLocked(snap.TenantID, event); err != nil {
		return err
	}
	m.snapshots[snap.SnapshotID] = cloneSnapshot(*snap)
	return nil
}

func (m *MemoryMetadataStore) GetSnapshot(_ context.Context, snapshotID string) (*SnapshotRecord, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	s, ok := m.snapshots[snapshotID]
	if !ok {
		return nil, ErrNotFound
	}
	cp := cloneSnapshot(s)
	return &cp, nil
}

func (m *MemoryMetadataStore) MarkSnapshotSuperseded(_ context.Context, snapshotID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if s, ok := m.snapshots[snapshotID]; ok {
		s.Superseded = true
		m.snapshots[snapshotID] = s
	}
	return nil
}

func (m *MemoryMetadataStore) ListGCandidateSnapshots(_ context.Context) ([]SnapshotRecord, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	referencedBySandbox := make(map[string]bool)
	for _, b := range m.sandboxes {
		if b.ActiveSnapshotID != "" {
			referencedBySandbox[b.ActiveSnapshotID] = true
		}
	}
	referencedAsParent := make(map[string]bool)
	for _, s := range m.snapshots {
		if s.ParentSnapshotID != "" {
			referencedAsParent[s.ParentSnapshotID] = true
		}
	}
	referencedByTemplate := make(map[string]bool)
	for _, t := range m.templates {
		if t.GoldenSnapshotID != "" {
			referencedByTemplate[t.GoldenSnapshotID] = true
		}
	}

	var out []SnapshotRecord
	for _, s := range m.snapshots {
		if s.Superseded && !referencedBySandbox[s.SnapshotID] && !referencedAsParent[s.SnapshotID] && !referencedByTemplate[s.SnapshotID] {
			out = append(out, cloneSnapshot(s))
		}
	}
	return out, nil
}

func (m *MemoryMetadataStore) UnpublishedSnapshot(_ context.Context) (string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, t := range m.templates {
		if t.Phase == TemplateCapturing && t.Build != nil {
			if _, ok := m.snapshots[t.Build.SnapshotID]; !ok {
				return t.Build.SnapshotID, nil
			}
		}
	}
	for _, sb := range m.sandboxes {
		for _, id := range []string{sb.PendingSnapshotID, sb.PendingPersistentSnapshotID} {
			if _, ok := m.snapshots[id]; id != "" && !ok {
				return id, nil
			}
		}
		if f := sb.PendingFork; f != nil {
			if _, ok := m.snapshots[f.SnapshotID]; !ok {
				return f.SnapshotID, nil
			}
		}
	}
	return "", nil
}

func (m *MemoryMetadataStore) ListAllSnapshots(_ context.Context) ([]SnapshotRecord, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]SnapshotRecord, 0, len(m.snapshots))
	for _, s := range m.snapshots {
		out = append(out, cloneSnapshot(s))
	}
	return out, nil
}

func (m *MemoryMetadataStore) DeleteSnapshot(_ context.Context, snapshotID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.snapshots, snapshotID)
	return nil
}

func cloneSnapshot(in SnapshotRecord) SnapshotRecord {
	in.EgressPolicy = in.EgressPolicy.Clone()
	return in
}
