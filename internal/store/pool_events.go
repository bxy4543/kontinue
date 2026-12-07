package store

import (
	"context"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/redis/go-redis/v9"
)

// Notifications are hints. Reconciliation reads the current writer's state
// again and periodically repairs missed events after disconnect or failover.
const poolEvents = "kt:pool:changed"

func (c *RedisRuntimeCatalog) WatchPool(ctx context.Context, notify func(string)) {
	sub := c.rdb.Subscribe(ctx, poolEvents)
	defer sub.Close()
	messages := sub.Channel()
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-messages:
			if !ok {
				return
			}
			notify(msg.Payload)
		}
	}
}

func (c *MemoryRuntimeCatalog) WatchPool(ctx context.Context, notify func(string)) {
	for {
		select {
		case <-ctx.Done():
			return
		case node := <-c.poolEvents:
			notify(node)
		}
	}
}

func (c *MemoryRuntimeCatalog) poolChanged(node string) {
	select {
	case c.poolEvents <- node:
	default:
	}
}

// A slot can be claimed before Kubernetes reports Ready. Both publication
// and ownership prove that it no longer consumes a startup permit.
func (c *RedisRuntimeCatalog) PublishedSlots(ctx context.Context, ids []string) (map[string]bool, error) {
	pipe := c.rdb.Pipeline()
	cmds := make(map[string]*redis.IntCmd, len(ids))
	for _, id := range ids {
		cmds[id] = pipe.Exists(ctx, protocol.RedisPrefixCarrierMeta+id, "kt:carrier:used:"+id)
	}
	if len(ids) > 0 {
		if _, err := pipe.Exec(ctx); err != nil {
			return nil, err
		}
	}
	done := make(map[string]bool, len(ids))
	for id, cmd := range cmds {
		done[id] = cmd.Val() > 0
	}
	return done, nil
}

func (c *MemoryRuntimeCatalog) PublishedSlots(_ context.Context, ids []string) (map[string]bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	done := make(map[string]bool, len(ids))
	for _, id := range ids {
		_, done[id] = c.usedSlots[id]
	}
	for _, slots := range c.idlePools {
		for _, slot := range slots {
			if _, ok := done[slot.SlotID]; ok {
				done[slot.SlotID] = true
			}
		}
	}
	return done, nil
}
