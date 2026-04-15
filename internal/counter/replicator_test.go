package counter

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"distcounter/internal/backoff"
	"distcounter/internal/types"
)

// fakeTransport simulates replication behavior in tests.
type fakeTransport struct {
	mu         sync.Mutex
	delivered  map[string][]types.IncrementEvent
	fail       map[string]int
	err        error
	alwaysFail map[string]bool
	calls      int32
}

func newFakeTransport() *fakeTransport {
	return &fakeTransport{
		delivered:  make(map[string][]types.IncrementEvent),
		fail:       make(map[string]int),
		alwaysFail: make(map[string]bool),
		err:        errors.New("simulated failure"),
	}
}

func (f *fakeTransport) Replicate(_ context.Context, peer string, ev types.IncrementEvent) error {
	atomic.AddInt32(&f.calls, 1)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.alwaysFail[peer] {
		return f.err
	}
	if n := f.fail[peer]; n > 0 {
		f.fail[peer] = n - 1
		return f.err
	}
	f.delivered[peer] = append(f.delivered[peer], ev)
	return nil
}

func (f *fakeTransport) setAlwaysFail(peer string, v bool) {
	f.mu.Lock()
	f.alwaysFail[peer] = v
	f.mu.Unlock()
}

func (f *fakeTransport) deliveredFor(peer string) []types.IncrementEvent {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]types.IncrementEvent, len(f.delivered[peer]))
	copy(out, f.delivered[peer])
	return out
}

// fakePeers provides a controllable peer list for tests.
type fakePeers struct {
	mu    sync.Mutex
	peers []string
}

func (f *fakePeers) Peers() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, len(f.peers))
	copy(out, f.peers)
	return out
}

func (f *fakePeers) set(peers ...string) {
	f.mu.Lock()
	f.peers = peers
	f.mu.Unlock()
}

func fastBackoff() *backoff.Exponential {
	return &backoff.Exponential{
		InitialInterval: time.Millisecond,
		MaxInterval:     2 * time.Millisecond,
		Multiplier:      2.0,
		MaxAttempts:     3,
	}
}

func TestReplicator_Broadcast_DeliversToAllPeers(t *testing.T) {
	tp := newFakeTransport()
	peers := &fakePeers{}
	peers.set("peer-a", "peer-b", "peer-c")

	r := NewReplicator(ReplicatorConfig{
		Transport:   tp,
		Peers:       peers,
		Backoff:     fastBackoff(),
		FlushPeriod: time.Hour,
	})

	e := types.IncrementEvent{OpID: "op-1", OriginID: "self", Delta: 1}
	r.Broadcast(context.Background(), e)

	for _, p := range []string{"peer-a", "peer-b", "peer-c"} {
		got := tp.deliveredFor(p)
		require.Len(t, got, 1)
		assert.Equal(t, "op-1", got[0].OpID)
	}
	assert.Equal(t, 0, r.PendingCount())
}

func TestReplicator_Broadcast_EmptyPeerList(t *testing.T) {
	tp := newFakeTransport()
	peers := &fakePeers{}
	r := NewReplicator(ReplicatorConfig{
		Transport: tp, Peers: peers,
		Backoff: fastBackoff(), FlushPeriod: time.Hour,
	})
	r.Broadcast(context.Background(), types.IncrementEvent{OpID: "op-x", Delta: 1})
	assert.Equal(t, int32(0), atomic.LoadInt32(&tp.calls))
}

func TestReplicator_Broadcast_RetriesThenQueues(t *testing.T) {
	tp := newFakeTransport()
	peers := &fakePeers{}
	peers.set("down")
	tp.setAlwaysFail("down", true)

	r := NewReplicator(ReplicatorConfig{
		Transport:   tp,
		Peers:       peers,
		Backoff:     fastBackoff(),
		FlushPeriod: time.Hour,
	})

	r.Broadcast(context.Background(), types.IncrementEvent{OpID: "op-2", Delta: 1})

	// Event should be queued after retry attempts are exhausted.
	assert.GreaterOrEqual(t, atomic.LoadInt32(&tp.calls), int32(3))
	assert.Equal(t, 1, r.PendingCount())
	assert.Equal(t, 1, r.PendingForPeer("down"))
}

func TestReplicator_Flush_DrainsPendingOncePeerRecovers(t *testing.T) {
	tp := newFakeTransport()
	peers := &fakePeers{}
	peers.set("flaky")
	tp.setAlwaysFail("flaky", true)

	r := NewReplicator(ReplicatorConfig{
		Transport:   tp,
		Peers:       peers,
		Backoff:     fastBackoff(),
		FlushPeriod: time.Hour,
	})

	r.Broadcast(context.Background(), types.IncrementEvent{OpID: "op-3", Delta: 1})
	require.Equal(t, 1, r.PendingCount())

	tp.setAlwaysFail("flaky", false)
	r.Flush(context.Background())

	assert.Equal(t, 0, r.PendingCount())
	assert.Len(t, tp.deliveredFor("flaky"), 1)
}

func TestReplicator_Flush_DropsBacklogForUnknownPeers(t *testing.T) {
	tp := newFakeTransport()
	peers := &fakePeers{}
	peers.set("gone")
	tp.setAlwaysFail("gone", true)

	r := NewReplicator(ReplicatorConfig{
		Transport:   tp,
		Peers:       peers,
		Backoff:     fastBackoff(),
		FlushPeriod: time.Hour,
	})
	r.Broadcast(context.Background(), types.IncrementEvent{OpID: "op-4", Delta: 1})
	require.Equal(t, 1, r.PendingCount())

	peers.set()
	r.Flush(context.Background())
	assert.Equal(t, 0, r.PendingCount())
}

func TestReplicator_Flush_LeavesEventsQueuedOnContinuedFailure(t *testing.T) {
	tp := newFakeTransport()
	peers := &fakePeers{}
	peers.set("still-down")
	tp.setAlwaysFail("still-down", true)

	r := NewReplicator(ReplicatorConfig{
		Transport:   tp,
		Peers:       peers,
		Backoff:     fastBackoff(),
		FlushPeriod: time.Hour,
	})
	r.Broadcast(context.Background(), types.IncrementEvent{OpID: "op-5", Delta: 1})
	require.Equal(t, 1, r.PendingCount())

	r.Flush(context.Background())
	assert.Equal(t, 1, r.PendingCount())
}

func TestReplicator_StartStop_RunsAndStopsFlushLoop(t *testing.T) {
	tp := newFakeTransport()
	peers := &fakePeers{}
	peers.set("p")
	tp.setAlwaysFail("p", true)

	r := NewReplicator(ReplicatorConfig{
		Transport:   tp,
		Peers:       peers,
		Backoff:     fastBackoff(),
		FlushPeriod: 5 * time.Millisecond,
	})
	r.Broadcast(context.Background(), types.IncrementEvent{OpID: "op-6", Delta: 1})
	require.Equal(t, 1, r.PendingCount())

	r.Start()
	time.Sleep(30 * time.Millisecond)
	assert.Equal(t, 1, r.PendingCount())

	tp.setAlwaysFail("p", false)
	assert.Eventually(t, func() bool {
		return r.PendingCount() == 0
	}, 200*time.Millisecond, 5*time.Millisecond)

	r.Stop()
	// Stop should be safe to call more than once.
	r.Stop()
}

func TestNewReplicator_AppliesDefaults(t *testing.T) {
	r := NewReplicator(ReplicatorConfig{
		Transport: newFakeTransport(),
		Peers:     &fakePeers{},
	})
	assert.Equal(t, 2*time.Second, r.flushPeriod)
	assert.Equal(t, 2*time.Second, r.sendTimeout)
	require.NotNil(t, r.backoff)
	require.NotNil(t, r.logger)
}
