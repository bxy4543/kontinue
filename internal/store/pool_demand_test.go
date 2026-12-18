package store

import (
	"testing"
	"time"
)

func TestDemandExpires(t *testing.T) {
	c := NewMemoryRuntimeCatalog()
	c.EnablePoolDemand()
	now := time.Now()
	c.demand["node"] = []time.Time{now.Add(-11 * time.Second), now}
	if n, _ := c.PoolDemand(t.Context(), "node"); n != 1 {
		t.Fatalf("recent claims %d", n)
	}
	c.demand["node"][1] = now.Add(-12 * time.Second)
	if n, _ := c.PoolDemand(t.Context(), "node"); n != 0 {
		t.Fatalf("expired claims %d", n)
	}
}
