package apiserver

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/internal/storetest"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

func TestVolumeAPIRejectsInvalidAndForeignMountsBeforePlacement(t *testing.T) {
	ctx := context.Background()
	meta := store.NewMemoryMetadataStore()
	volume := &store.VolumeRecord{TenantID: "owner", VolumeID: "fixture"}
	if err := meta.CreateVolume(ctx, volume); err != nil {
		t.Fatal(err)
	}
	parent := &store.SandboxRecord{
		TenantID:         "caller",
		SandboxID:        "parent",
		State:            store.SandboxStateSuspended,
		ActiveSnapshotID: "snap",
	}
	if err := meta.CreateSandbox(ctx, parent); err != nil {
		t.Fatal(err)
	}
	s := NewServer(ServerConfig{
		Meta:       meta,
		Catalog:    store.NewMemoryRuntimeCatalog(),
		TenantKeys: TenantKeys{sha256.Sum256([]byte("test-key")): "caller"},
	})
	defer s.Close()
	for _, tc := range []struct {
		path, body string
		want       int
	}{
		{"/v1/volumes", `{"volumeId":"."}`, http.StatusBadRequest},
		{"/v1/sandboxes", `{"sandboxId":"new","volumes":[{"volumeId":"..","mountPath":"/data"}]}`, http.StatusBadRequest},
		{"/v1/sandboxes", `{"sandboxId":"new","volumes":[{"volumeId":"fixture","mountPath":"/data"}]}`, http.StatusNotFound},
		{"/v1/sandboxes/parent/fork", `{"children":[{"volumes":[{"volumeId":"fixture","mountPath":"/data"}]}]}`, http.StatusNotFound},
	} {
		r := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.body))
		r.Header.Set("Authorization", "Bearer test-key")
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, r)
		if w.Code != tc.want {
			t.Fatalf("%s: got %d, want %d", tc.path, w.Code, tc.want)
		}
	}
	got, err := meta.GetSandbox(ctx, "parent")
	if err != nil || got.PendingFork != nil {
		t.Fatal("invalid fork left pending operation")
	}
	if _, err := meta.GetSandbox(ctx, "new"); !errors.Is(err, store.ErrNotFound) {
		t.Fatal("invalid create persisted sandbox")
	}
	// Background workers do not carry the HTTP caller. They must use the
	// durable sandbox owner when resolving both old and current records.
	parent.Volumes = []protocol.VolumeMount{{VolumeID: volume.VolumeID, MountPath: "/data", ReadOnly: true}}
	if _, err := s.runtimeVolumeMounts(ctx, parent); !errors.Is(err, store.ErrNotFound) {
		t.Fatal("worker resolved foreign backing directory")
	}
	parent.TenantID = "owner"
	mounts, err := s.runtimeVolumeMounts(ctx, parent)
	if err != nil || mounts[0].VolumeID != volume.StorageID || !mounts[0].ReadOnly || parent.Volumes[0].VolumeID != volume.VolumeID {
		t.Fatalf("incorrect runtime/public volume projection: %v, %v", mounts, err)
	}
}

func TestPendingForkPreservesExplicitEmptyVolumes(t *testing.T) {
	ctx := t.Context()
	meta := store.NewMemoryMetadataStore()
	s := NewServer(ServerConfig{Meta: meta, Catalog: store.NewMemoryRuntimeCatalog()})
	defer s.Close()
	for _, id := range []string{"parent-volume", "child-volume"} {
		if err := meta.CreateVolume(ctx, &store.VolumeRecord{TenantID: "owner", VolumeID: id}); err != nil {
			t.Fatal(err)
		}
	}
	if err := storetest.PublishSnapshot(ctx, meta, &store.SnapshotRecord{TenantID: "owner", CarrierTier: "default", ManifestDigest: storetest.ManifestDigest, SourceExecutionID: 1, SnapshotID: "snap", Kind: protocol.SnapshotKindSessionSuspend}); err != nil {
		t.Fatal(err)
	}
	fork := &store.PendingFork{
		ForkReceipt: store.ForkReceipt{OperationID: "op", ChildIDs: []string{"inherit", "clear", "override"}},
		SnapshotID:  "snap", Children: []store.ForkChildConfig{
			{}, {Volumes: []protocol.VolumeMount{}}, {Volumes: []protocol.VolumeMount{{VolumeID: "child-volume", MountPath: "/other"}}},
		},
	}
	// Round-trip the JSON stored by PostgreSQL before the reconciler takes over.
	raw, err := json.Marshal(fork)
	if err != nil {
		t.Fatal(err)
	}
	parent := &store.SandboxRecord{SandboxID: "parent", TenantID: "owner", State: store.SandboxStateSuspended, ActiveSnapshotID: "snap", Volumes: []protocol.VolumeMount{{VolumeID: "parent-volume", MountPath: "/work"}}}
	if err := json.Unmarshal(raw, &parent.PendingFork); err != nil {
		t.Fatal(err)
	}
	if err := meta.CreateSandbox(ctx, parent); err != nil {
		t.Fatal(err)
	}
	if _, err := s.prepareFork(ctx, "parent", nil, "op"); err != nil {
		t.Fatal(err)
	}
	for id, want := range map[string][]protocol.VolumeMount{"inherit": parent.Volumes, "clear": {}, "override": fork.Children[2].Volumes} {
		child, err := meta.GetSandbox(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(child.Volumes, want) {
			t.Errorf("%s: got %v, want %v", id, child.Volumes, want)
		}
	}
}
