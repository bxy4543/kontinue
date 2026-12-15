package store

import (
	"context"
	"sync"
	"time"

	"golang.org/x/sync/semaphore"
)

// MemoryMetadataStore provides transactional metadata for tests and local development.
type MemoryMetadataStore struct {
	snapshotLocks  *semaphore.Weighted
	mu             sync.RWMutex
	templates      map[string]TemplateRecord
	snapshots      map[string]SnapshotRecord
	snapshotClaims map[string]snapshotClaim
	sandboxes      map[string]SandboxRecord
	volumes        map[string]VolumeRecord
	deliveries     map[[2]string]*queuedWebhook
	webhooks       map[string]WebhookRecord
	deleteReceipts map[[2]string]time.Time
	forkEvents     map[string]ForkEventIntent
	forkReceipts   map[[2]string]ForkReceipt
	leaders        map[string]bool
}

func NewMemoryMetadataStore() *MemoryMetadataStore {
	return &MemoryMetadataStore{
		snapshotLocks:  semaphore.NewWeighted(snapshotLockCapacity),
		templates:      make(map[string]TemplateRecord),
		snapshots:      make(map[string]SnapshotRecord),
		snapshotClaims: make(map[string]snapshotClaim),
		sandboxes:      make(map[string]SandboxRecord),
		volumes:        make(map[string]VolumeRecord),
		deliveries:     make(map[[2]string]*queuedWebhook),
		webhooks:       make(map[string]WebhookRecord),
		deleteReceipts: make(map[[2]string]time.Time),
		forkEvents:     make(map[string]ForkEventIntent),
		forkReceipts:   make(map[[2]string]ForkReceipt),
		leaders:        make(map[string]bool),
	}
}

func (*MemoryMetadataStore) Ping(ctx context.Context) error { return ctx.Err() }

func (m *MemoryMetadataStore) TryLeader(_ context.Context, name string) (func(), bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.leaders[name] {
		return func() {}, false, nil
	}
	m.leaders[name] = true
	return func() {
		m.mu.Lock()
		delete(m.leaders, name)
		m.mu.Unlock()
	}, true, nil
}

func (m *MemoryMetadataStore) Initialize(_ context.Context) error { return nil }
