package store

import (
	"context"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

func (m *MemoryMetadataStore) CreateSandboxFromSnapshot(ctx context.Context, build SandboxIntentBuilder) error {
	release, err := m.LockSnapshotSet(ctx, false)
	if err != nil {
		return err
	}
	defer release()
	sb, err := build(m)
	if err != nil {
		return err
	}
	return m.CreateSandbox(ctx, sb)
}

func (m *MemoryMetadataStore) CreateSandbox(_ context.Context, sbx *SandboxRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.sandboxes[sbx.SandboxID]; ok {
		return ErrSandboxExists
	}
	if sbx.CreateKey != "" {
		for _, existing := range m.sandboxes {
			if existing.CreateKey == sbx.CreateKey {
				return ErrSandboxExists
			}
		}
	}
	if err := m.checkVolumeOwners(sbx); err != nil {
		return err
	}
	m.insertSandbox(sbx)
	return nil
}
func (m *MemoryMetadataStore) insertSandbox(sbx *SandboxRecord) {
	sbx.TenantID = ownerID(sbx.TenantID)
	now := time.Now().UTC()
	if sbx.CreatedAt.IsZero() {
		sbx.CreatedAt = now
	}
	sbx.UpdatedAt = now
	m.sandboxes[sbx.SandboxID] = cloneSandbox(*sbx)
}

func (m *MemoryMetadataStore) GetSandbox(_ context.Context, sandboxID string) (*SandboxRecord, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	s, ok := m.sandboxes[sandboxID]
	if !ok {
		return nil, ErrNotFound
	}
	cp := cloneSandbox(s)
	return &cp, nil
}

func (m *MemoryMetadataStore) ListSandboxes(_ context.Context) ([]SandboxRecord, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]SandboxRecord, 0, len(m.sandboxes))
	for _, sandbox := range m.sandboxes {
		out = append(out, cloneSandbox(sandbox))
	}
	slices.SortFunc(out, func(a, b SandboxRecord) int {
		if a.CreatedAt.After(b.CreatedAt) {
			return -1
		}
		if a.CreatedAt.Before(b.CreatedAt) {
			return 1
		}
		return strings.Compare(a.SandboxID, b.SandboxID)
	})
	return out, nil
}

func (m *MemoryMetadataStore) SaveSandbox(ctx context.Context, sbx *SandboxRecord) error {
	return m.SaveSandboxWithEvent(ctx, sbx, nil)
}

func (m *MemoryMetadataStore) SaveSandboxWithEvent(_ context.Context, sbx *SandboxRecord, event WebhookBuilder) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.sandboxes[sbx.SandboxID]; !exists {
		return ErrNotFound
	}
	if err := m.checkVolumeOwners(sbx); err != nil {
		return err
	}
	sbx.TenantID = ownerID(sbx.TenantID)
	sbx.UpdatedAt = time.Now().UTC()
	if err := m.buildWebhookLocked(sbx.TenantID, event); err != nil {
		return err
	}
	m.sandboxes[sbx.SandboxID] = cloneSandbox(*sbx)
	return nil
}

func (m *MemoryMetadataStore) GetForkReceipt(_ context.Context, sourceID, requestKey string) (*ForkReceipt, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	r, ok := m.forkReceipts[[2]string{sourceID, requestKey}]
	if !ok {
		return nil, ErrNotFound
	}
	r.ChildIDs = slices.Clone(r.ChildIDs)
	return &r, nil
}

func (m *MemoryMetadataStore) CommitFork(_ context.Context, source *SandboxRecord, children []*SandboxRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	fork := source.PendingFork
	ids := make(map[string]bool, len(children))
	for _, child := range children {
		if _, ok := m.sandboxes[child.SandboxID]; ok || ids[child.SandboxID] {
			return ErrSandboxExists
		}
		if err := m.checkVolumeOwners(child); err != nil {
			return err
		}
		ids[child.SandboxID] = true
	}
	if _, ok := m.sandboxes[source.SandboxID]; !ok {
		return ErrNotFound
	}
	intent := forkEventIntent(source, children)
	if _, exists := m.forkEvents[intent.OperationID]; exists {
		return ErrTransitionLocked
	}
	m.forkEvents[intent.OperationID] = intent
	for _, child := range children {
		m.insertSandbox(child)
	}
	if fork.RequestKey != "" {
		r := fork.ForkReceipt
		r.ChildIDs = slices.Clone(r.ChildIDs)
		m.forkReceipts[[2]string{source.SandboxID, fork.RequestKey}] = r
	}
	if snap := m.snapshots[fork.SnapshotID]; snap.Kind == protocol.SnapshotKindLiveFork {
		snap.Superseded = true
		m.snapshots[snap.SnapshotID] = snap
	}
	updated := cloneSandbox(*source)
	updated.PendingFork = nil
	updated.UpdatedAt = time.Now().UTC()
	m.sandboxes[source.SandboxID] = updated
	return nil
}

func (m *MemoryMetadataStore) NodeActivating(_ context.Context, nodeID string) (bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, s := range m.sandboxes {
		if (s.State == SandboxStateCreating || s.State == SandboxStateResuming) && s.PendingPlacement != nil && s.PendingPlacement.Slot.NodeID == nodeID {
			return true, nil
		}
	}
	for _, t := range m.templates {
		if t.Phase == "Starting" && t.Build != nil && t.Build.Slot.NodeID == nodeID {
			return true, nil
		}
	}
	return false, nil
}

func (m *MemoryMetadataStore) ListSandboxesToSweep(_ context.Context) ([]SandboxRecord, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []SandboxRecord
	for _, s := range m.sandboxes {
		if s.State == SandboxStateDeleting || s.State == SandboxStateCreating || s.State == SandboxStateResuming || s.State == SandboxStateRunning || s.State == SandboxStateSuspending || (s.State == SandboxStateSuspended && (s.CurrentSlotID != "" || s.PendingFork != nil)) || (s.State == SandboxStateFailed && (s.CurrentSlotID != "" || s.PendingPlacement != nil)) {
			out = append(out, cloneSandbox(s))
		}
	}
	return out, nil
}

func (m *MemoryMetadataStore) DeleteSandbox(_ context.Context, sandboxID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.deleteSandboxLocked(sandboxID)
	return nil
}

func (m *MemoryMetadataStore) DeleteSandboxWithEvent(_ context.Context, id string, event WebhookEvent) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	tenant, ok := m.deleteSandboxLocked(id)
	if !ok {
		return false, nil
	}
	return m.enqueueWebhookLocked(tenant, event), nil
}

func (m *MemoryMetadataStore) deleteSandboxLocked(sandboxID string) (string, bool) {
	sb, ok := m.sandboxes[sandboxID]
	if !ok {
		return "", false
	}
	tenant := ownerID(sb.TenantID)
	m.deleteReceipts[[2]string{sandboxID, tenant}] = time.Now().Add(SandboxDeleteReceiptTTL)
	delete(m.sandboxes, sandboxID)
	for key := range m.forkReceipts {
		if key[0] == sandboxID {
			delete(m.forkReceipts, key)
		}
	}
	return tenant, true
}

func (m *MemoryMetadataStore) HasSandboxDeleteReceipt(_ context.Context, id, tenant string) (bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.deleteReceipts[[2]string{id, ownerID(tenant)}].After(time.Now()), nil
}

func (m *MemoryMetadataStore) PruneSandboxDeleteReceipts(_ context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	maps.DeleteFunc(m.deleteReceipts, func(_ [2]string, until time.Time) bool { return !until.After(now) })
	return nil
}

func cloneSandbox(in SandboxRecord) SandboxRecord {
	in.EgressPolicy = in.EgressPolicy.Clone()
	if in.RestoreViewCopiedBytes != nil {
		size := *in.RestoreViewCopiedBytes
		in.RestoreViewCopiedBytes = &size
	}
	if in.PendingFork != nil {
		f := *in.PendingFork
		f.ChildIDs = slices.Clone(f.ChildIDs)
		f.EnvVars = maps.Clone(f.EnvVars)
		f.Children = cloneForkChildren(f.Children)
		in.PendingFork = &f
	}
	if in.PendingPlacement != nil {
		p := *in.PendingPlacement
		in.PendingPlacement = &p
	}
	if in.EnvVars != nil {
		cp := make(map[string]string, len(in.EnvVars))
		for k, v := range in.EnvVars {
			cp[k] = v
		}
		in.EnvVars = cp
	}
	if in.Metadata != nil {
		in.Metadata = maps.Clone(in.Metadata)
	}
	if in.Volumes != nil {
		in.Volumes = slices.Clone(in.Volumes)
	}
	return in
}

func cloneForkChildren(children []ForkChildConfig) []ForkChildConfig {
	if children == nil {
		return nil
	}
	out := make([]ForkChildConfig, len(children))
	for i, child := range children {
		out[i] = child
		out[i].EgressPolicy = child.EgressPolicy.Clone()
		out[i].EnvVars = maps.Clone(child.EnvVars)
		out[i].Metadata = maps.Clone(child.Metadata)
		out[i].Volumes = slices.Clone(child.Volumes)
		if child.IdleTimeoutSeconds != nil {
			value := *child.IdleTimeoutSeconds
			out[i].IdleTimeoutSeconds = &value
		}
		if child.CPUMillis != nil {
			value := *child.CPUMillis
			out[i].CPUMillis = &value
		}
		if child.MemoryBytes != nil {
			value := *child.MemoryBytes
			out[i].MemoryBytes = &value
		}
	}
	return out
}
