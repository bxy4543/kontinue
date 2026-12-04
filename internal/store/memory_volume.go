package store

import (
	"context"
	"maps"
	"slices"
	"strings"
)

func (m *MemoryMetadataStore) CreateVolume(_ context.Context, volume *VolumeRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.volumes[volume.VolumeID]; exists {
		return ErrVolumeExists
	}
	event, err := volume.prepareCreation()
	if err != nil {
		return err
	}
	m.volumes[volume.VolumeID] = cloneVolume(*volume)
	m.enqueueWebhookLocked(ownerID(volume.TenantID), event)
	return nil
}

func (m *MemoryMetadataStore) GetVolume(_ context.Context, volumeID string) (*VolumeRecord, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	volume, ok := m.volumes[volumeID]
	if !ok {
		return nil, ErrNotFound
	}
	cp := cloneVolume(volume)
	return &cp, nil
}

func (m *MemoryMetadataStore) ListVolumes(_ context.Context) ([]VolumeRecord, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]VolumeRecord, 0, len(m.volumes))
	for _, volume := range m.volumes {
		out = append(out, cloneVolume(volume))
	}
	slices.SortFunc(out, func(a, b VolumeRecord) int {
		if a.CreatedAt.After(b.CreatedAt) {
			return -1
		}
		if a.CreatedAt.Before(b.CreatedAt) {
			return 1
		}
		return strings.Compare(a.VolumeID, b.VolumeID)
	})
	return out, nil
}

func (m *MemoryMetadataStore) DeleteVolume(_ context.Context, v *VolumeRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	current, ok := m.volumes[v.VolumeID]
	if !ok || v.StorageID != current.StorageID || v.TenantID != current.TenantID {
		return ErrNotFound
	}
	for _, sb := range m.sandboxes {
		if sb.State != SandboxStateTerminated && slices.Contains(sb.volumeIDs(), v.VolumeID) {
			return ErrTransitionLocked
		}
	}
	event, err := v.deletionEvent()
	if err != nil {
		return err
	}
	delete(m.volumes, v.VolumeID)
	m.enqueueWebhookLocked(ownerID(current.TenantID), event)
	return nil
}

func cloneVolume(in VolumeRecord) VolumeRecord {
	in.Metadata = maps.Clone(in.Metadata)
	return in
}
