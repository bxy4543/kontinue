package apiserver

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/internal/storetest"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/storage"
	"google.golang.org/grpc"
	"lukechampine.com/blake3"
)

type unreliableCAS struct {
	*storage.LocalFSBackend
	unreadable  string
	undeletable string
	deletes     int
}

func (c *unreliableCAS) GetManifest(ctx context.Context, id string) (*protocol.SnapshotManifest, error) {
	if id == c.unreadable {
		return nil, errors.New("temporary manifest failure")
	}
	return c.LocalFSBackend.GetManifest(ctx, id)
}
func (c *unreliableCAS) DeleteBlob(ctx context.Context, key string) error {
	c.deletes++
	if key == c.undeletable {
		return errors.New("temporary delete failure")
	}
	return c.LocalFSBackend.DeleteBlob(ctx, key)
}

type reviewNode struct {
	protocol.NodeControlServer
	replies chan *protocol.CaptureReview
}

func (n *reviewNode) ReviewCapturedChunks(_ context.Context, r *protocol.CaptureReview) (*protocol.CaptureReviewResponse, error) {
	n.replies <- r
	return &protocol.CaptureReviewResponse{Accepted: true}, nil
}

func TestSnapshotGCRetriesWithoutDeletingSharedPages(t *testing.T) {
	ctx := context.Background()
	backend, err := storage.NewLocalFSBackend(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cas := &unreliableCAS{LocalFSBackend: backend}
	meta := store.NewMemoryMetadataStore()
	server := NewServer(ServerConfig{Meta: meta, Catalog: store.NewMemoryRuntimeCatalog(), CAS: cas})
	defer server.Close()
	hash := func(data string) string { return fmt.Sprintf("%x", blake3.Sum256([]byte(data))) }
	save := func(id string, doomed bool, pages ...string) {
		t.Helper()
		mf := &protocol.SnapshotManifest{
			SchemaVersion:     1,
			SnapshotID:        id,
			Kind:              protocol.SnapshotKindSessionSuspend,
			BaseImage:         "image",
			IncludeMemory:     true,
			PagesImgTotalSize: int64(len(pages)),
			ChunkSize:         1,
			DirtyChunkCount:   int32(len(pages)),
			DirtyMemoryBytes:  int64(len(pages)),
			CheckpointImgHash: hash("c"),
			CheckpointImgSize: 1,
			PagesMetaImgHash:  hash(""),
			Fingerprint: protocol.CompatibilityFingerprint{
				Architecture:   "amd64",
				CPUProfileHash: "cpu",
				RunscVersion:   "runsc-test",
			},
		}
		for i, page := range pages {
			h := hash(page)
			mf.Chunks = append(mf.Chunks, protocol.ChunkRef{
				Index:      uint32(i),
				Offset:     int64(i),
				Length:     1,
				Blake3Hash: h,
			})
			if err := cas.PutBlob(ctx, storage.ChunkKey(h), strings.NewReader(page), int64(len(page))); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := cas.PutManifest(ctx, id, mf); err != nil {
			t.Fatal(err)
		}
		digest, err := mf.CheckpointDigest()
		if err != nil {
			t.Fatal(err)
		}
		if err := storetest.PublishSnapshot(ctx, meta, &store.SnapshotRecord{
			TenantID:          "local",
			CarrierTier:       "default",
			SourceExecutionID: 1,
			ManifestDigest:    digest,
			SnapshotID:        id,
			Superseded:        doomed,
			TotalMemoryBytes:  mf.PagesImgTotalSize,
			Kind:              mf.Kind,
			BaseImage:         mf.BaseImage,
			DirtyMemoryBytes:  mf.DirtyMemoryBytes,
			DirtyChunks:       mf.DirtyChunkCount,
			Fingerprint:       mf.Fingerprint,
		}); err != nil {
			t.Fatal(err)
		}
	}
	save("old", true, "s", "u", "p")
	save("active", false, "s")
	cas.unreadable = "active"
	if err := server.collectSnapshots(ctx); err == nil || cas.deletes != 0 {
		t.Fatalf("incomplete mark: err=%v deletes=%d", err, cas.deletes)
	}
	cas.unreadable = ""
	active, err := cas.GetManifest(ctx, "active")
	if err != nil {
		t.Fatal(err)
	}
	for _, damage := range []func(*protocol.SnapshotManifest){
		func(m *protocol.SnapshotManifest) { m.Chunks[0].Blake3Hash = "incomplete" },
		func(m *protocol.SnapshotManifest) { m.Chunks[0].Blake3Hash = hash("u") },
		// A valid zero run can hide a live shared object. Its counters now disagree with the catalog.
		func(m *protocol.SnapshotManifest) {
			m.Chunks[0] = protocol.ChunkRef{Length: 1, ZeroChunk: true}
			m.DirtyMemoryBytes, m.DirtyChunkCount, m.ZeroChunkCount = 0, 0, 1
		},
		func(m *protocol.SnapshotManifest) { m.BaseImage = "another-image" },
	} {
		changed := *active
		changed.Chunks = append([]protocol.ChunkRef(nil), active.Chunks...)
		damage(&changed)
		if _, err := cas.PutManifest(ctx, "active", &changed); err != nil {
			t.Fatal(err)
		}
		if err := server.collectSnapshots(ctx); err == nil || cas.deletes != 0 {
			t.Fatalf("corrupt live manifest allowed a sweep: err=%v deletes=%d", err, cas.deletes)
		}
	}
	if _, err := cas.PutManifest(ctx, "active", active); err != nil {
		t.Fatal(err)
	}
	pending := &store.SandboxRecord{
		TenantID:          "local",
		SandboxID:         "publisher",
		State:             store.SandboxStateSuspending,
		PendingSnapshotID: "new",
	}
	if err := meta.CreateSandbox(ctx, pending); err != nil {
		t.Fatal(err)
	}
	if err := server.collectSnapshots(ctx); err == nil || cas.deletes != 0 {
		t.Fatalf("collection after publisher replacement: err=%v deletes=%d", err, cas.deletes)
	}
	publish, err := meta.LockSnapshotSet(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	deadline, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	err = server.collectSnapshots(deadline)
	cancel()
	save("new", false, "p")
	publish()
	if !errors.Is(err, context.DeadlineExceeded) || cas.deletes != 0 {
		t.Fatalf("GC overlapped pending upload: %v", err)
	}
	cas.undeletable = storage.ArtifactKey("old", protocol.ManifestFileName)
	if err := server.collectSnapshots(ctx); err == nil {
		t.Fatal("expected delete error")
	}
	if _, err := meta.GetSnapshot(ctx, "old"); err != nil {
		t.Fatal("lost retry record", err)
	}
	cas.undeletable = ""
	if err := server.collectSnapshots(ctx); err != nil {
		t.Fatal(err)
	}
	for hash, want := range map[string]bool{hash("s"): true, hash("u"): false, hash("p"): true} {
		got, err := cas.HasBlob(ctx, storage.ChunkKey(hash))
		if err != nil || got != want {
			t.Fatalf("chunk %s: exists=%t err=%v", hash, got, err)
		}
	}
	if _, err := meta.GetSnapshot(ctx, "old"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("candidate remains: %v", err)
	}
	// With no remote GC candidates left, local orphans still need a complete
	// global mark. A live reference must survive even if its remote copy is lost.
	t.Run("CaptureReview", func(t *testing.T) {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		node := &reviewNode{replies: make(chan *protocol.CaptureReview, 4)}
		worker := grpc.NewServer()
		protocol.RegisterNodeControlServer(worker, node)
		go func() { _ = worker.Serve(lis) }()
		defer worker.Stop()
		if err := cas.DeleteBlob(ctx, storage.ChunkKey(hash("s"))); err != nil {
			t.Fatal(err)
		}
		proposal := &protocol.CaptureReview{ID: hash("proposal"), Hashes: []string{hash("s"), hash("u"), hash("p")}}
		hb := protocol.NodeHeartbeat{NodeID: "worker", GRPCAddr: lis.Addr().String(), CaptureReview: proposal}
		publish := func() {
			t.Helper()
			if err := server.cfg.Catalog.UpsertNodeHeartbeat(ctx, hb, time.Minute); err != nil {
				t.Fatal(err)
			}
		}
		publish()
		if err := server.collectSnapshots(ctx); err != nil || len(node.replies) != 0 {
			t.Fatal("review without pressure", err)
		}
		hb.ArenaPressure = true
		publish()
		cas.unreadable = "active"
		if err := server.collectSnapshots(ctx); err == nil || len(node.replies) != 0 {
			t.Fatal("approved incomplete mark")
		}
		cas.unreadable = ""
		if err := server.collectSnapshots(ctx); err != nil {
			t.Fatal(err)
		}
		select {
		case reply := <-node.replies:
			if reply.ID != proposal.ID || len(reply.Hashes) != 1 || reply.Hashes[0] != hash("u") {
				t.Fatal("live hash approved or orphan withheld")
			}
		default:
			t.Fatal("worker did not receive approval")
		}
		if err := meta.CreateSandbox(ctx, &store.SandboxRecord{TenantID: "local", SandboxID: "pending-review", State: store.SandboxStateSuspending, PendingSnapshotID: "upload"}); err != nil {
			t.Fatal(err)
		}
		if err := server.collectSnapshots(ctx); err == nil || len(node.replies) != 0 {
			t.Fatal("approved during upload")
		}
	})
}

func TestDeleteSupersedesInterruptedSnapshotIntents(t *testing.T) {
	ctx := context.Background()
	meta := store.NewMemoryMetadataStore()
	server := NewServer(ServerConfig{Meta: meta, Catalog: store.NewMemoryRuntimeCatalog()})
	defer server.Close()

	for _, snap := range []*store.SnapshotRecord{
		{
			TenantID:          "local",
			CarrierTier:       "default",
			SourceExecutionID: 1,
			ManifestDigest:    storetest.ManifestDigest,
			SnapshotID:        "pending-suspend",
			Kind:              protocol.SnapshotKindSessionSuspend,
		},
		{
			TenantID:          "local",
			CarrierTier:       "default",
			SourceExecutionID: 1,
			ManifestDigest:    storetest.ManifestDigest,
			SnapshotID:        "pending-fork",
			Kind:              protocol.SnapshotKindLiveFork,
		},
	} {
		if err := storetest.PublishSnapshot(ctx, meta, snap); err != nil {
			t.Fatal(err)
		}
	}
	if err := meta.CreateSandbox(ctx, &store.SandboxRecord{
		TenantID:          "local",
		SandboxID:         "suspending",
		State:             store.SandboxStateSuspending,
		ExecutionID:       1,
		LifecycleID:       "suspend-life",
		PendingSnapshotID: "pending-suspend",
	}); err != nil {
		t.Fatal(err)
	}
	if err := meta.CreateSandbox(ctx, &store.SandboxRecord{
		TenantID:    "local",
		SandboxID:   "forking",
		State:       store.SandboxStateFailed,
		ExecutionID: 1,
		LifecycleID: "fork-life",
		PendingFork: &store.PendingFork{SnapshotID: "pending-fork"},
	}); err != nil {
		t.Fatal(err)
	}

	if err := server.DeleteSandbox(ctx, "suspending"); err != nil {
		t.Fatal(err)
	}
	if err := server.DeleteSandbox(ctx, "forking"); err != nil {
		t.Fatal(err)
	}
	candidates, err := meta.ListGCandidateSnapshots(ctx)
	if err != nil || len(candidates) != 2 {
		t.Fatalf("interrupted snapshot intents were not made GC candidates: candidates=%+v err=%v", candidates, err)
	}
}

type beforeSandboxInsert struct {
	store.MetadataStore
	before func(context.Context) error
}

func (m beforeSandboxInsert) CreateSandboxFromSnapshot(ctx context.Context, build store.SandboxIntentBuilder) error {
	return m.MetadataStore.CreateSandboxFromSnapshot(ctx, func(sources store.SandboxSources) (*store.SandboxRecord, error) {
		sb, err := build(sources)
		if err != nil {
			return nil, err
		}
		return sb, m.before(ctx)
	})
}

func TestRestorePinsSnapshotBeforeGCRechecksReachability(t *testing.T) {
	withMetadataStores(t, func(t *testing.T, meta store.MetadataStore) {
		ctx := t.Context()
		id := "restore-pin-" + randHex(6)
		snap := &store.SnapshotRecord{
			CarrierTier:       "default",
			ManifestDigest:    storetest.ManifestDigest,
			SnapshotID:        id,
			TenantID:          localTenant,
			Kind:              protocol.SnapshotKindPersistent,
			BaseImage:         "image",
			SourceExecutionID: 3,
		}
		if err := storetest.PublishSnapshot(ctx, meta, snap); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = meta.DeleteSnapshot(t.Context(), id) })
		hook := beforeSandboxInsert{
			MetadataStore: meta,
			before: func(ctx context.Context) error {
				// DELETE can retire the snapshot after the create request selected it.
				if err := meta.MarkSnapshotSuperseded(ctx, id); err != nil {
					return err
				}
				check, cancel := context.WithTimeout(ctx, 80*time.Millisecond)
				defer cancel()
				unlock, err := meta.LockSnapshotSet(check, true)
				if err == nil {
					unlock()
					return errors.New("GC could delete objects before the sandbox pinned the snapshot")
				}
				if check.Err() != context.DeadlineExceeded {
					return err
				}
				return nil
			},
		}
		server := NewServer(ServerConfig{Meta: hook, Catalog: store.NewMemoryRuntimeCatalog()})
		defer server.Close()
		_, err := server.CreateSandbox(ctx, CreateSandboxRequest{SandboxID: id, SnapshotID: id})
		if !errors.Is(err, store.ErrNoIdleCarrierSlot) {
			t.Fatalf("create did not reach placement: %v", err)
		}
		t.Cleanup(func() { _ = meta.DeleteSandbox(t.Context(), id) })
		// The lock is released before placement. The durable CREATING row now
		// protects the snapshot, including while there is no worker capacity.
		check, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		unlock, err := meta.LockSnapshotSet(check, true)
		if err != nil {
			t.Fatal(err)
		}
		defer unlock()
		candidates, err := meta.ListGCandidateSnapshots(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, candidate := range candidates {
			if candidate.SnapshotID == id {
				t.Fatal("a pinned snapshot remained eligible for deletion")
			}
		}
	})
}

func TestFailedCaptureBlocksGCUntilRelease(t *testing.T) {
	withMetadataStores(t, func(t *testing.T, meta store.MetadataStore) {
		ctx := t.Context()
		s := NewServer(ServerConfig{Meta: meta, Catalog: store.NewMemoryRuntimeCatalog()})
		defer s.Close()
		for _, kind := range []protocol.SnapshotKind{protocol.SnapshotKindSessionSuspend, protocol.SnapshotKindLiveFork} {
			id := "failed-" + randHex(6)
			box := &store.SandboxRecord{SandboxID: id, TenantID: "one", ExecutionID: 1, LifecycleID: "life", State: store.SandboxStateFailed, CurrentSlotID: "unreleased"}
			capture := store.SnapshotCapture{SourceID: id, SnapshotID: id + "-pending", SlotID: box.CurrentSlotID, ExecutionID: 1, LifecycleID: "life", TenantID: "one", Kind: kind}
			if kind == protocol.SnapshotKindLiveFork {
				box.PendingFork = &store.PendingFork{SnapshotID: capture.SnapshotID}
			} else {
				box.PendingSnapshotID = capture.SnapshotID
			}
			if err := meta.CreateSandbox(ctx, box); err != nil {
				t.Fatal(err)
			}
			defer meta.DeleteSandbox(ctx, id)
			if _, err := meta.ClaimSnapshot(ctx, capture); err != nil {
				t.Fatal(err)
			}
			s.reconcileFailed(ctx, box)
			if pending, err := meta.UnpublishedSnapshot(ctx); err != nil || pending != capture.SnapshotID {
				t.Fatalf("lost barrier before release: %q %v", pending, err)
			}

			// A previous controller already released the slot, but left the intent behind.
			box.CurrentSlotID = ""
			if err := meta.SaveSandbox(ctx, box); err != nil {
				t.Fatal(err)
			}
			s.RunEvictionAndGCSweep(ctx)
			if pending, err := meta.UnpublishedSnapshot(ctx); err != nil || pending != "" {
				t.Fatalf("stale barrier after release: %q %v", pending, err)
			}
			snap := &store.SnapshotRecord{TenantID: "one", SourceSandboxID: id, SourceExecutionID: capture.ExecutionID, SnapshotID: capture.SnapshotID, ManifestDigest: storetest.ManifestDigest, CarrierTier: "default", Kind: kind}
			if err := meta.PublishSnapshot(ctx, capture, snap, nil); !errors.Is(err, store.ErrStaleExecutionFence) {
				t.Fatalf("late publication: %v", err)
			}
		}
	})
}

func TestRetireFailedCaptureChecksPublicationIdentity(t *testing.T) {
	withMetadataStores(t, func(t *testing.T, meta store.MetadataStore) {
		ctx := t.Context()
		s := NewServer(ServerConfig{Meta: meta, Catalog: store.NewMemoryRuntimeCatalog()})
		defer s.Close()
		snap := &store.SnapshotRecord{
			TenantID: "owner", SourceSandboxID: randHex(8), SourceExecutionID: 1,
			SnapshotID: randHex(8), Kind: protocol.SnapshotKindLiveFork,
			ManifestDigest: storetest.ManifestDigest, CarrierTier: protocol.DefaultCarrierTier,
			BootstrapToken: randHex(8),
		}
		if err := storetest.PublishSnapshot(ctx, meta, snap); err != nil {
			t.Fatal(err)
		}
		defer meta.DeleteSnapshot(ctx, snap.SnapshotID)
		failed := store.SandboxRecord{
			State: store.SandboxStateFailed, SandboxID: snap.SourceSandboxID, TenantID: snap.TenantID,
			ExecutionID: snap.SourceExecutionID, BootstrapToken: snap.BootstrapToken,
			PendingFork: &store.PendingFork{SnapshotID: snap.SnapshotID},
		}
		for name, change := range map[string]func(*store.SandboxRecord){
			"foreign tenant":      func(sb *store.SandboxRecord) { sb.TenantID = "another" },
			"replaced execution":  func(sb *store.SandboxRecord) { sb.ExecutionID++ },
			"different bootstrap": func(sb *store.SandboxRecord) { sb.BootstrapToken = randHex(8) },
			"active snapshot":     func(sb *store.SandboxRecord) { sb.ActiveSnapshotID = snap.SnapshotID },
		} {
			other := failed
			change(&other)
			if err := s.retireFailedCaptures(ctx, &other); err != nil {
				t.Fatal(err)
			}
			if got, err := meta.GetSnapshot(ctx, snap.SnapshotID); err != nil || got.Superseded {
				t.Fatalf("%s: incorrectly retired capture or lookup failed: %v", name, err)
			}
		}
		// Retrying after an interruption between retirement and SaveSandbox is safe.
		for range 2 {
			if err := s.retireFailedCaptures(ctx, &failed); err != nil {
				t.Fatal(err)
			}
			if got, err := meta.GetSnapshot(ctx, snap.SnapshotID); err != nil || !got.Superseded {
				t.Fatalf("published failed capture was not retired: %v", err)
			}
		}
	})
}
