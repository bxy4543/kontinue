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

func TestColdAlternative(t *testing.T) {
	t.Run("memory", func(t *testing.T) { checkColdAlternative(t, store.NewMemoryRuntimeCatalog()) })
	t.Run("redis", func(t *testing.T) {
		endpoint := os.Getenv("KONTINUE_TEST_REDIS")
		if endpoint == "" {
			t.Skip("Redis endpoint not provided")
		}
		c, err := store.OpenRedisRuntimeCatalog(endpoint)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		checkColdAlternative(t, c)
	})
}

func checkColdAlternative(t *testing.T, c store.RuntimeCatalog) {
	ctx := t.Context()
	timerNode := rand.Text()
	for _, below := range []bool{true, true} {
		d, err := c.ObserveDeficit(ctx, timerNode, below)
		if err != nil || d >= 0 {
			t.Fatal(d, err)
		}
	}
	if d, err := c.ObserveDeficit(ctx, timerNode, false); err != nil || d < 0 {
		t.Fatal(d, err)
	}
	if d, err := c.ObserveDeficit(ctx, timerNode, false); err != nil || d >= 0 {
		t.Fatal("duplicate refill", d, err)
	}
	writer, err := c.WriterID(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 24 {
		node, life, tier := rand.Text(), rand.Text(), rand.Text()
		dedicated := protocol.CarrierSlot{NodeID: node, Tier: tier, SlotID: rand.Text(), NetworkReadyOnly: true}
		spare := protocol.CarrierSlot{NodeID: node, Tier: tier, SlotID: rand.Text()}
		must := func(err error) {
			t.Helper()
			if err != nil {
				t.Fatal(err)
			}
		}
		must(c.RegisterIdleSlot(ctx, spare))
		must(c.ExpectColdCarrier(ctx, life, node, tier, dedicated.SlotID, time.Minute))
		if _, err := c.ReserveColdAlternative(ctx, node, tier, life, "stale"); !errors.Is(err, store.ErrNoIdleCarrierSlot) {
			t.Fatal("replaced intent claimed a slot", err)
		}
		if i == 0 {
			must(c.FinishReservation(ctx, life, true))
			if _, err := c.ReserveColdAlternative(ctx, node, tier, life, dedicated.SlotID); !errors.Is(err, store.ErrNoIdleCarrierSlot) {
				t.Fatal("cancelled intent claimed a slot", err)
			}
			left, err := c.ClaimIdleSlot(ctx, node, tier)
			must(err)
			if *left != spare {
				t.Fatal(left)
			}
			continue
		}
		// Force each ordering once, then race discovery against the locked claim.
		start := make(chan struct{})
		done := make(chan error, 1)
		go func() {
			<-start
			_, err := c.RegisterColdCarrier(ctx, dedicated, life, writer)
			done <- err
		}()
		if i != 1 {
			close(start)
		}
		if i == 2 {
			must(<-done)
		}
		winner, err := c.ReserveColdAlternative(ctx, node, tier, life, dedicated.SlotID)
		if i == 1 {
			close(start)
		}
		if i != 2 {
			must(<-done)
		}
		must(err)
		replay, err := c.LookupReservation(ctx, life)
		must(err)
		if *replay != *winner {
			t.Fatal("reservation changed", winner, replay)
		}
		expected, err := c.ExpectedColdCarrier(ctx, life)
		must(err)
		if expected != "" {
			t.Fatal("winner left a pending expectation")
		}
		switch winner.Allocation {
		case store.AllocationAlternative:
			if winner.Slot != spare || i == 2 {
				t.Fatal(winner)
			}
			if n, err := c.CountIdleSlots(ctx, node, tier); err != nil || n != 0 {
				t.Fatal("network-only loser entered pool", n, err)
			}
			dedicated.NetworkReadyOnly = false
			ok, err := c.RegisterColdCarrier(ctx, dedicated, life, writer)
			must(err)
			if !ok {
				t.Fatal("completed loser did not enter pool")
			}
		case store.AllocationDedicated:
			if winner.Slot != dedicated || i == 1 {
				t.Fatal(winner)
			}
		default:
			t.Fatal(winner)
		}
		left, err := c.ClaimIdleSlot(ctx, node, tier)
		must(err)
		if left.SlotID == winner.Slot.SlotID || left.NetworkReadyOnly {
			t.Fatal("invalid loser", left)
		}
		must(c.FinishReservation(ctx, life, false))
	}
}
