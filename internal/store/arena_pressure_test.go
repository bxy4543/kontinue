package store_test

import (
	"crypto/rand"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

func TestPressureFencesNewReservationsOnly(t *testing.T) {
	t.Run("memory", func(t *testing.T) { checkPressure(t, store.NewMemoryRuntimeCatalog()) })
	t.Run("redis", func(t *testing.T) {
		endpoint := os.Getenv("KONTINUE_TEST_REDIS")
		if endpoint == "" {
			t.Skip("set KONTINUE_TEST_REDIS to a disposable Redis instance")
		}
		c, err := store.OpenRedisRuntimeCatalog(endpoint)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		checkPressure(t, c)
	})
}

func checkPressure(t *testing.T, c store.RuntimeCatalog) {
	ctx := t.Context()
	node, life, pending := rand.Text(), rand.Text(), rand.Text()
	tier := protocol.DefaultCarrierTier
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	blocked := func(err error) {
		t.Helper()
		if !errors.Is(err, store.ErrNoIdleCarrierSlot) {
			t.Fatalf("pressure bypass: %v", err)
		}
	}
	heartbeat := func(pressure bool) {
		t.Helper()
		must(c.UpsertNodeHeartbeat(ctx, protocol.NodeHeartbeat{NodeID: node, ArenaPressure: pressure}, time.Minute))
	}
	heartbeat(false)
	slots := []string{rand.Text(), rand.Text()}
	for _, id := range slots {
		must(c.RegisterIdleSlot(ctx, protocol.CarrierSlot{SlotID: id, NodeID: node, Tier: tier}))
	}
	first, err := c.ReservePreferredIdleSlot(ctx, node, tier, life, slots[0])
	must(err)
	cold := protocol.CarrierSlot{NodeID: node, Tier: tier, NetworkReadyOnly: true, SlotID: rand.Text()}
	must(c.ExpectColdCarrier(ctx, pending, node, tier, cold.SlotID, time.Minute))
	heartbeat(true)
	// Pressure arriving after a placement read must still fence the claim.
	_, err = c.ReserveIdleSlot(ctx, node, tier, rand.Text())
	blocked(err)
	_, err = c.ReservePreferredIdleSlot(ctx, node, tier, rand.Text(), slots[1])
	blocked(err)
	_, err = c.ReserveColdAlternative(ctx, node, tier, pending, cold.SlotID)
	blocked(err)
	blocked(c.ExpectColdCarrier(ctx, pending, node, tier, rand.Text(), time.Minute))
	replay, err := c.ReserveIdleSlot(ctx, node, tier, life)
	must(err)
	if replay.Slot.SlotID != first.Slot.SlotID {
		t.Fatal("replay replaced a reservation")
	}
	writer, err := c.WriterID(ctx)
	must(err)
	published, err := c.RegisterColdCarrier(ctx, cold, pending, writer)
	must(err)
	if !published {
		t.Fatal("pressure revoked a submitted Pod")
	}
	after, err := c.LookupReservation(ctx, pending)
	must(err)
	if after == nil || after.Slot.SlotID != cold.SlotID {
		t.Fatal("pending intent lost")
	}
	heartbeat(false)
	spare, err := c.ReserveIdleSlot(ctx, node, tier, rand.Text())
	must(err)
	if spare.Slot.SlotID != slots[1] {
		t.Fatal("rejected claims consumed capacity")
	}
}
