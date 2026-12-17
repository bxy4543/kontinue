package apiserver

import (
	"errors"
	"testing"
	"time"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

func TestPlacementRetainsPressuredWorkerOnlyForReplay(t *testing.T) {
	c := store.NewMemoryRuntimeCatalog()
	ctx := t.Context()
	set := func(node string, pressure bool) {
		t.Helper()
		if err := c.UpsertNodeHeartbeat(ctx, protocol.NodeHeartbeat{NodeID: node, ArenaPressure: pressure}, time.Minute); err != nil {
			t.Fatal(err)
		}
	}
	for _, node := range []string{"origin", "alternate"} {
		set(node, false)
		for _, suffix := range []string{"-a", "-b"} {
			if err := c.RegisterIdleSlot(ctx, protocol.CarrierSlot{SlotID: node + suffix, NodeID: node, Tier: protocol.DefaultCarrierTier}); err != nil {
				t.Fatal(err)
			}
		}
	}
	p := NewPlacementEngine(c, nil)
	claim := func(id, want string) string {
		t.Helper()
		d, err := p.SelectAndClaimSlot(ctx, PlacementRequest{LifecycleID: id, OriginNodeID: "origin"})
		if want == "" {
			if !errors.Is(err, store.ErrNoIdleCarrierSlot) {
				t.Fatalf("wanted no capacity, got %v", err)
			}
			return ""
		}
		if err != nil || d.Node.NodeID != want {
			t.Fatalf("placement %s = %+v, %v", id, d, err)
		}
		return d.Slot.SlotID
	}
	previous := claim("first", "origin")
	set("origin", true)
	if claim("first", "origin") != previous {
		t.Fatal("reassigned existing lifecycle")
	}
	claim("second", "alternate")
	set("alternate", true)
	claim("third", "")
	set("origin", false)
	claim("third", "origin")
}
