package apiserver

import (
	"context"
	"errors"
	"testing"

	"github.com/kontinue-sh/kontinue/internal/storetest"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

func TestSnapshotRestoreUsesCapturedTierWithoutOriginalTemplate(t *testing.T) {
	withMetadataStores(t, func(t *testing.T, meta store.MetadataStore) {
		ctx := context.WithValue(t.Context(), principalKey{}, principal{tenant: "original"})
		server := NewServer(ServerConfig{Meta: meta, Catalog: store.NewMemoryRuntimeCatalog()})
		defer server.Close()
		id := randHex(8)
		create := func(name, snapshot, override, want string) {
			t.Helper()
			boxID := name + "-" + id
			_, err := server.CreateSandbox(ctx, CreateSandboxRequest{SandboxID: boxID, Tier: override, SnapshotID: snapshot})
			if !errors.Is(err, store.ErrNoIdleCarrierSlot) {
				t.Fatalf("restore %s: %v", name, err)
			}
			t.Cleanup(func() { _ = meta.DeleteSandbox(t.Context(), boxID) })
			sb, err := meta.GetSandbox(ctx, boxID)
			if err != nil {
				t.Fatal(err)
			}
			if sb.Tier != want || sb.TemplateID != id || sb.ActiveSnapshotID != snapshot {
				t.Fatalf("restore %s selected tier %q, template %q and snapshot %q", name, sb.Tier, sb.TemplateID, sb.ActiveSnapshotID)
			}
		}
		snap := &store.SnapshotRecord{
			SourceExecutionID: 1,
			ManifestDigest:    storetest.ManifestDigest,
			SnapshotID:        "golden-" + id,
			Kind:              protocol.SnapshotKindGoldenTemplate,
			TemplateID:        id,
			TenantID:          "original",
			BaseImage:         "source-image",
			CarrierTier:       "large",
		}
		if err := storetest.PublishSnapshot(ctx, meta, snap); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = meta.DeleteSnapshot(t.Context(), snap.SnapshotID) })
		create("golden", snap.SnapshotID, "", "large")
		create("override", snap.SnapshotID, "custom", "custom")
		tpl := &store.TemplateRecord{
			TemplateID: id,
			TenantID:   "original",
			BaseImage:  "image",
			Tier:       "small",
			Phase:      "Ready",
		}
		if err := meta.CreateTemplate(ctx, tpl); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = meta.DeleteTemplate(t.Context(), id) })
		create("existing", snap.SnapshotID, "", "large")
		if err := meta.DeleteTemplate(ctx, id); err != nil {
			t.Fatal(err)
		}
		create("deleted", snap.SnapshotID, "", "large")
		tpl.TenantID, tpl.Tier = "different", "private"
		if err := meta.CreateTemplate(ctx, tpl); err != nil {
			t.Fatal(err)
		}
		create("replaced", snap.SnapshotID, "", "large")
		other := context.WithValue(ctx, principalKey{}, principal{tenant: "different"})
		_, err := server.CreateSandbox(other, CreateSandboxRequest{SandboxID: "other-" + id, SnapshotID: snap.SnapshotID})
		if !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("replacement template owner accessed snapshot: %v", err)
		}
	})
}
