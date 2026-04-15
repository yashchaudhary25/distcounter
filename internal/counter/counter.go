// Package counter implements an in-memory counter with idempotent updates.
package counter

import (
	"sync"

	"distcounter/internal/types"
)

// Counter stores applied events and ensures thread-safe updates.
type Counter struct {
	mu     sync.RWMutex
	value  int64
	events map[string]types.IncrementEvent
}

// New creates a new counter instance.
func New() *Counter {
	return &Counter{events: make(map[string]types.IncrementEvent)}
}

// Apply adds the event if it hasn't been seen before.
func (c *Counter) Apply(ev types.IncrementEvent) (int64, bool) {
	if ev.OpID == "" {
		// Ignore events without an ID.
		c.mu.RLock()
		v := c.value
		c.mu.RUnlock()
		return v, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, seen := c.events[ev.OpID]; seen {
		return c.value, false
	}
	c.events[ev.OpID] = ev
	c.value += ev.Delta
	return c.value, true
}

// Value returns the current counter value.
func (c *Counter) Value() int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.value
}

// SeenCount returns number of unique events applied.
func (c *Counter) SeenCount() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.events)
}

// HasSeen checks if an event was already applied.
func (c *Counter) HasSeen(opID string) bool {
	c.mu.RLock()
	_, ok := c.events[opID]
	c.mu.RUnlock()
	return ok
}

// Snapshot returns all known events.
func (c *Counter) Snapshot() []types.IncrementEvent {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]types.IncrementEvent, 0, len(c.events))
	for _, ev := range c.events {
		out = append(out, ev)
	}
	return out
}

// Merge applies a batch of events and returns how many were new.
func (c *Counter) Merge(events []types.IncrementEvent) int {
	added := 0
	for _, ev := range events {
		if _, applied := c.Apply(ev); applied {
			added++
		}
	}
	return added
}
