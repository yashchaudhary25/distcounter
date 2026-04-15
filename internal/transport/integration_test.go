package transport_test

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"distcounter/internal/counter"
	"distcounter/internal/discovery"
	"distcounter/internal/transport"
	"distcounter/internal/types"
)

// testNode holds the state for a test node.
type testNode struct {
	addr   string
	cnt    *counter.Counter
	disc   *discovery.Discovery
	repl   *counter.Replicator
	server *transport.Server
	client *transport.Client
	ln     net.Listener
	nextOp atomic.Int64
}

// spawnNode starts a fully wired node on a random local port.
func spawnNode(t *testing.T) *testNode {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()

	client := transport.NewClient(500 * time.Millisecond)

	disc := discovery.New(discovery.Config{
		SelfID:          addr,
		Transport:       client,
		HeartbeatPeriod: 50 * time.Millisecond,
		FailureTimeout:  300 * time.Millisecond,
	})

	cnt := counter.New()
	repl := counter.NewReplicator(counter.ReplicatorConfig{
		Transport:   client,
		Peers:       disc,
		FlushPeriod: 50 * time.Millisecond,
		SendTimeout: 500 * time.Millisecond,
	})

	node := &testNode{
		addr:   addr,
		cnt:    cnt,
		disc:   disc,
		repl:   repl,
		client: client,
		ln:     ln,
	}

	handler := &transport.Handler{
		SelfID: addr,
		OnJoin: func(peerID string) []string {
			disc.AddPeer(peerID)
			return append(disc.Peers(), addr)
		},
		OnHeartbeat: func(peerID string) []string {
			disc.Touch(peerID)
			return append(disc.Peers(), addr)
		},
		OnGetPeers: func() []string {
			return append(disc.Peers(), addr)
		},
		OnIncrement: func(ctx context.Context) (int64, string, error) {
			opID := addr + "-" + strconv.FormatInt(node.nextOp.Add(1), 10)
			ev := types.IncrementEvent{OpID: opID, OriginID: addr, Delta: 1}
			value, _ := cnt.Apply(ev)
			go repl.Broadcast(context.Background(), ev)
			return value, opID, nil
		},
		OnReplicate: func(_ context.Context, ev types.IncrementEvent) error {
			cnt.Apply(ev)
			return nil
		},
		OnGetCount:    cnt.Value,
		OnGetSnapshot: cnt.Snapshot,
	}

	server := transport.NewServer(addr, handler)
	node.server = server
	go func() { _ = server.Serve(ln) }()

	disc.Start(context.Background())
	repl.Start()

	require.Eventually(t, func() bool {
		resp, err := http.Get("http://" + addr + "/healthz")
		if err != nil {
			return false
		}
		resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, 2*time.Second, 10*time.Millisecond)

	return node
}

func (n *testNode) stop() {
	n.disc.Stop()
	n.repl.Stop()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = n.server.Shutdown(ctx)
}

func TestIntegration_JoinPropagatesMembership(t *testing.T) {
	a := spawnNode(t)
	defer a.stop()
	b := spawnNode(t)
	defer b.stop()
	c := spawnNode(t)
	defer c.stop()

	b.disc.Join(context.Background(), []string{a.addr})
	c.disc.Join(context.Background(), []string{b.addr})

	assert.Eventually(t, func() bool {
		return a.disc.HasPeer(b.addr) && a.disc.HasPeer(c.addr) &&
			b.disc.HasPeer(a.addr) && b.disc.HasPeer(c.addr) &&
			c.disc.HasPeer(a.addr) && c.disc.HasPeer(b.addr)
	}, 3*time.Second, 20*time.Millisecond, "all nodes should learn each other")
}

func TestIntegration_IncrementPropagatesToAllPeers(t *testing.T) {
	a := spawnNode(t)
	defer a.stop()
	b := spawnNode(t)
	defer b.stop()
	c := spawnNode(t)
	defer c.stop()

	b.disc.Join(context.Background(), []string{a.addr})
	c.disc.Join(context.Background(), []string{a.addr})

	require.Eventually(t, func() bool {
		return a.disc.HasPeer(b.addr) && a.disc.HasPeer(c.addr) &&
			b.disc.HasPeer(a.addr) && b.disc.HasPeer(c.addr) &&
			c.disc.HasPeer(a.addr) && c.disc.HasPeer(b.addr)
	}, 3*time.Second, 20*time.Millisecond)

	const perNode = 25
	var wg sync.WaitGroup

	for _, node := range []*testNode{a, b, c} {
		wg.Add(1)
		go func(n *testNode) {
			defer wg.Done()
			for i := 0; i < perNode; i++ {
				_, err := n.client.Increment(context.Background(), n.addr)
				assert.NoError(t, err)
			}
		}(node)
	}
	wg.Wait()

	total := int64(3 * perNode)
	assert.Eventually(t, func() bool {
		return a.cnt.Value() == total && b.cnt.Value() == total && c.cnt.Value() == total
	}, 3*time.Second, 20*time.Millisecond,
		fmt.Sprintf("values converged: a=%d b=%d c=%d (expected %d)",
			a.cnt.Value(), b.cnt.Value(), c.cnt.Value(), total))
}

func TestIntegration_DedupOnDirectReplicate(t *testing.T) {
	a := spawnNode(t)
	defer a.stop()
	b := spawnNode(t)
	defer b.stop()

	b.disc.Join(context.Background(), []string{a.addr})
	require.Eventually(t, func() bool {
		return a.disc.HasPeer(b.addr) && b.disc.HasPeer(a.addr)
	}, 2*time.Second, 10*time.Millisecond)

	ev := types.IncrementEvent{OpID: "dup-1", OriginID: a.addr, Delta: 1}
	require.NoError(t, b.client.Replicate(context.Background(), b.addr, ev))
	require.NoError(t, b.client.Replicate(context.Background(), b.addr, ev))

	assert.EqualValues(t, 1, b.cnt.Value())
	assert.Equal(t, 1, b.cnt.SeenCount())
}

func TestIntegration_PeerRemovedAfterNodeDeparts(t *testing.T) {
	a := spawnNode(t)
	defer a.stop()
	b := spawnNode(t)

	b.disc.Join(context.Background(), []string{a.addr})
	require.Eventually(t, func() bool {
		return a.disc.HasPeer(b.addr) && b.disc.HasPeer(a.addr)
	}, 2*time.Second, 10*time.Millisecond)

	b.stop()

	assert.Eventually(t, func() bool {
		return !a.disc.HasPeer(b.addr)
	}, 3*time.Second, 50*time.Millisecond)
}

func TestIntegration_NewNodeCatchesUpViaSnapshot(t *testing.T) {
	a := spawnNode(t)
	defer a.stop()

	for i := 0; i < 5; i++ {
		_, err := a.client.Increment(context.Background(), a.addr)
		require.NoError(t, err)
	}
	require.EqualValues(t, 5, a.cnt.Value())

	b := spawnNode(t)
	defer b.stop()

	b.disc.Join(context.Background(), []string{a.addr})
	snap, err := b.client.Snapshot(context.Background(), a.addr)
	require.NoError(t, err)

	assert.Equal(t, 5, b.cnt.Merge(snap))
	assert.EqualValues(t, 5, b.cnt.Value())
}

func TestIntegration_MembershipConverges_NodeChurn(t *testing.T) {
	a := spawnNode(t)
	defer a.stop()
	b := spawnNode(t)
	defer b.stop()

	b.disc.Join(context.Background(), []string{a.addr})
	require.Eventually(t, func() bool {
		return a.disc.HasPeer(b.addr) && b.disc.HasPeer(a.addr)
	}, 2*time.Second, 10*time.Millisecond)

	c := spawnNode(t)
	c.disc.Join(context.Background(), []string{a.addr})

	require.Eventually(t, func() bool {
		return a.disc.HasPeer(c.addr) && b.disc.HasPeer(c.addr)
	}, 2*time.Second, 10*time.Millisecond)

	c.stop()

	assert.Eventually(t, func() bool {
		return !a.disc.HasPeer(c.addr) && !b.disc.HasPeer(c.addr)
	}, 3*time.Second, 50*time.Millisecond)
}
