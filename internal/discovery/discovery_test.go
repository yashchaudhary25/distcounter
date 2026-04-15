package discovery

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeTransport is a test transport with controllable responses.
type fakeTransport struct {
	mu            sync.Mutex
	joinResponses map[string][]string
	hbResponses   map[string][]string
	failJoin      map[string]error
	failHB        map[string]error
	joinCalls     int32
	hbCalls       int32
}

func newFakeTransport() *fakeTransport {
	return &fakeTransport{
		joinResponses: make(map[string][]string),
		hbResponses:   make(map[string][]string),
		failJoin:      make(map[string]error),
		failHB:        make(map[string]error),
	}
}

func (f *fakeTransport) Join(_ context.Context, target, _ string) ([]string, error) {
	atomic.AddInt32(&f.joinCalls, 1)
	f.mu.Lock()
	defer f.mu.Unlock()
	if e, ok := f.failJoin[target]; ok {
		return nil, e
	}
	return append([]string(nil), f.joinResponses[target]...), nil
}

func (f *fakeTransport) Heartbeat(_ context.Context, target, _ string) ([]string, error) {
	atomic.AddInt32(&f.hbCalls, 1)
	f.mu.Lock()
	defer f.mu.Unlock()
	if e, ok := f.failHB[target]; ok {
		return nil, e
	}
	return append([]string(nil), f.hbResponses[target]...), nil
}

func TestDiscovery_SelfAndHasPeer(t *testing.T) {
	d := New(Config{SelfID: "self:1", Transport: newFakeTransport()})
	assert.Equal(t, "self:1", d.SelfID())
	assert.False(t, d.HasPeer("x"))
}

func TestDiscovery_AddPeer_RejectsSelfAndEmpty(t *testing.T) {
	d := New(Config{SelfID: "self:1", Transport: newFakeTransport()})
	assert.False(t, d.AddPeer(""))
	assert.False(t, d.AddPeer("self:1"))
	assert.True(t, d.AddPeer("peer:2"))
	assert.False(t, d.AddPeer("peer:2"))
	assert.True(t, d.HasPeer("peer:2"))
}

func TestDiscovery_AddPeer_DoesNotRefreshLastSeen(t *testing.T) {
	var now atomic.Int64
	now.Store(1000)
	d := New(Config{
		SelfID:    "self:1",
		Transport: newFakeTransport(),
		Clock:     func() time.Time { return time.Unix(now.Load(), 0) },
	})
	require.True(t, d.AddPeer("peer:2"))
	now.Store(2000)
	require.False(t, d.AddPeer("peer:2"))

	d.mu.RLock()
	ps := d.peers["peer:2"]
	d.mu.RUnlock()

	// lastSeen should remain unchanged on re-add
	assert.Equal(t, time.Unix(1000, 0), ps.lastSeen)
}

func TestDiscovery_Touch_RefreshesLastSeen(t *testing.T) {
	var now atomic.Int64
	now.Store(1000)
	d := New(Config{
		SelfID:    "self:1",
		Transport: newFakeTransport(),
		Clock:     func() time.Time { return time.Unix(now.Load(), 0) },
	})
	require.True(t, d.AddPeer("peer:2"))
	now.Store(2000)
	d.Touch("peer:2")

	d.mu.RLock()
	ps := d.peers["peer:2"]
	d.mu.RUnlock()
	assert.Equal(t, time.Unix(2000, 0), ps.lastSeen)
}

func TestDiscovery_RemovePeer(t *testing.T) {
	d := New(Config{SelfID: "self:1", Transport: newFakeTransport()})
	d.AddPeer("peer:2")
	assert.True(t, d.RemovePeer("peer:2"))
	assert.False(t, d.RemovePeer("peer:2"))
	assert.False(t, d.HasPeer("peer:2"))
}

func TestDiscovery_Touch_AddsUnknownPeer(t *testing.T) {
	added := make(chan string, 2)
	d := New(Config{
		SelfID:      "self:1",
		Transport:   newFakeTransport(),
		OnPeerAdded: func(id string) { added <- id },
	})
	d.Touch("peer:new")
	assert.True(t, d.HasPeer("peer:new"))

	select {
	case id := <-added:
		assert.Equal(t, "peer:new", id)
	case <-time.After(time.Second):
		t.Fatal("OnPeerAdded not called")
	}
}

func TestDiscovery_Touch_SkipsSelfAndEmpty(t *testing.T) {
	d := New(Config{SelfID: "self:1", Transport: newFakeTransport()})
	d.Touch("")
	d.Touch("self:1")
	assert.Empty(t, d.Peers())
}

func TestDiscovery_Peers_ExcludesSelf(t *testing.T) {
	d := New(Config{SelfID: "self:1", Transport: newFakeTransport()})
	d.AddPeer("a")
	d.AddPeer("b")
	d.AddPeer("c")
	assert.Equal(t, []string{"a", "b", "c"}, d.Peers())
}

func TestDiscovery_Merge_AddsAll(t *testing.T) {
	d := New(Config{SelfID: "self:1", Transport: newFakeTransport()})
	d.Merge([]string{"a", "b", "self:1", "a"})
	assert.Equal(t, []string{"a", "b"}, d.Peers())
}

func TestDiscovery_Join_BootstrapsFromSeeds(t *testing.T) {
	tp := newFakeTransport()
	tp.joinResponses["seed:1"] = []string{"peer:a", "peer:b"}
	tp.failJoin["seed:2"] = errors.New("offline")

	d := New(Config{SelfID: "self:1", Transport: tp})
	d.Join(context.Background(), []string{"", "self:1", "seed:1", "seed:2"})

	assert.True(t, d.HasPeer("seed:1"))
	assert.True(t, d.HasPeer("seed:2"))
	assert.True(t, d.HasPeer("peer:a"))
	assert.True(t, d.HasPeer("peer:b"))
	assert.Equal(t, int32(2), atomic.LoadInt32(&tp.joinCalls))
}

func TestDiscovery_Tick_MergesPeerListFromHeartbeat(t *testing.T) {
	tp := newFakeTransport()
	tp.hbResponses["peer:a"] = []string{"peer:b"}
	tp.hbResponses["peer:b"] = []string{"peer:a"}

	d := New(Config{SelfID: "self:1", Transport: tp, HeartbeatPeriod: 10 * time.Millisecond})
	d.AddPeer("peer:a")

	d.tick(context.Background())

	assert.True(t, d.HasPeer("peer:a"))
	assert.True(t, d.HasPeer("peer:b"))
}

func TestDiscovery_Tick_RemovesPeerAfterFailureTimeout(t *testing.T) {
	tp := newFakeTransport()
	tp.failHB["peer:x"] = errors.New("timeout")

	var now atomic.Int64
	now.Store(1000)
	removed := make(chan string, 1)

	d := New(Config{
		SelfID:          "self:1",
		Transport:       tp,
		HeartbeatPeriod: 10 * time.Millisecond,
		FailureTimeout:  100 * time.Millisecond,
		Clock:           func() time.Time { return time.Unix(now.Load(), 0) },
		OnPeerRemoved:   func(id string) { removed <- id },
	})

	d.AddPeer("peer:x")
	now.Add(1)
	d.tick(context.Background())

	select {
	case id := <-removed:
		assert.Equal(t, "peer:x", id)
	case <-time.After(time.Second):
		t.Fatal("peer was not removed")
	}
	assert.False(t, d.HasPeer("peer:x"))
}

func TestDiscovery_StartStop_RunsAndStopsLoop(t *testing.T) {
	tp := newFakeTransport()
	d := New(Config{
		SelfID:          "self:1",
		Transport:       tp,
		HeartbeatPeriod: 5 * time.Millisecond,
	})
	d.Start(context.Background())
	time.Sleep(20 * time.Millisecond)
	d.Stop()
	d.Stop()
}

func TestDiscovery_CancelCtxStopsLoop(t *testing.T) {
	tp := newFakeTransport()
	d := New(Config{
		SelfID:          "self:1",
		Transport:       tp,
		HeartbeatPeriod: 5 * time.Millisecond,
	})
	ctx, cancel := context.WithCancel(context.Background())
	d.Start(ctx)
	cancel()

	done := make(chan struct{})
	go func() { d.Stop(); close(done) }()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("discovery did not stop")
	}
}

func TestNewDiscovery_AppliesDefaults(t *testing.T) {
	d := New(Config{SelfID: "self:1", Transport: newFakeTransport()})
	assert.Equal(t, 2*time.Second, d.heartbeatPeriod)
	assert.Equal(t, 6*time.Second, d.failureTimeout)
	require.NotNil(t, d.logger)
	require.NotNil(t, d.clock)
}
