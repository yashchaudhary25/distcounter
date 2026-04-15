package counter

import (
	"strconv"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"distcounter/internal/types"
)

func ev(id, origin string, delta int64) types.IncrementEvent {
	return types.IncrementEvent{OpID: id, OriginID: origin, Delta: delta}
}

func TestCounter_NewIsZero(t *testing.T) {
	c := New()
	assert.EqualValues(t, 0, c.Value())
	assert.Equal(t, 0, c.SeenCount())
	assert.False(t, c.HasSeen("anything"))
}

func TestCounter_Apply_NewEvent(t *testing.T) {
	c := New()
	v, ok := c.Apply(ev("op-1", "node-a", 1))
	require.True(t, ok)
	assert.EqualValues(t, 1, v)
	assert.Equal(t, 1, c.SeenCount())
	assert.True(t, c.HasSeen("op-1"))
}

func TestCounter_Apply_DuplicateIsIdempotent(t *testing.T) {
	c := New()
	_, ok := c.Apply(ev("op-1", "node-a", 1))
	require.True(t, ok)
	v, ok := c.Apply(ev("op-1", "node-a", 1))
	require.False(t, ok)
	assert.EqualValues(t, 1, v)
	assert.Equal(t, 1, c.SeenCount())
}

func TestCounter_Apply_EmptyOpIDRejected(t *testing.T) {
	c := New()
	v, ok := c.Apply(types.IncrementEvent{OpID: "", Delta: 1})
	require.False(t, ok)
	assert.EqualValues(t, 0, v)
	assert.Equal(t, 0, c.SeenCount())
}

func TestCounter_Apply_ArbitraryDelta(t *testing.T) {
	c := New()
	c.Apply(ev("a", "n", 5))
	c.Apply(ev("b", "n", 3))
	c.Apply(ev("c", "n", -2))
	assert.EqualValues(t, 6, c.Value())
	assert.Equal(t, 3, c.SeenCount())
}

func TestCounter_Snapshot_ReturnsAllEvents(t *testing.T) {
	c := New()
	c.Apply(ev("a", "n", 1))
	c.Apply(ev("b", "n", 1))
	c.Apply(ev("c", "n", 1))
	snap := c.Snapshot()
	assert.Len(t, snap, 3)
	ids := map[string]struct{}{}
	for _, e := range snap {
		ids[e.OpID] = struct{}{}
	}
	assert.Equal(t, 3, len(ids))
}

func TestCounter_Merge_AddsOnlyNew(t *testing.T) {
	c := New()
	c.Apply(ev("a", "n1", 1))
	added := c.Merge([]types.IncrementEvent{
		ev("a", "n1", 1), // already applied
		ev("b", "n2", 1),
		ev("c", "n3", 1),
	})
	assert.Equal(t, 2, added)
	assert.EqualValues(t, 3, c.Value())
	assert.Equal(t, 3, c.SeenCount())
}

func TestCounter_ConcurrentIncrements_AreRaceFree(t *testing.T) {
	c := New()
	const goroutines = 20
	const perG = 200
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		go func(gid int) {
			defer wg.Done()
			for i := 0; i < perG; i++ {
				c.Apply(ev("op-"+strconv.Itoa(gid)+"-"+strconv.Itoa(i), "n", 1))
			}
		}(g)
	}
	wg.Wait()
	assert.EqualValues(t, goroutines*perG, c.Value())
	assert.Equal(t, goroutines*perG, c.SeenCount())
}

func TestCounter_ConcurrentDuplicatesDeduplicate(t *testing.T) {
	c := New()
	const goroutines = 50
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		go func() {
			defer wg.Done()
			c.Apply(ev("shared", "n", 1))
		}()
	}
	wg.Wait()
	assert.EqualValues(t, 1, c.Value())
	assert.Equal(t, 1, c.SeenCount())
}
