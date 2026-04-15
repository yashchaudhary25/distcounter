// Package discovery manages peer membership and heartbeat-based liveness.
package discovery

import (
	"context"
	"sort"
	"sync"
	"time"
)

// Transport defines network calls used for peer discovery.
type Transport interface {
	Join(ctx context.Context, target, selfID string) ([]string, error)
	Heartbeat(ctx context.Context, target, selfID string) ([]string, error)
}

// Logger is a minimal logging interface.
type Logger interface {
	Printf(format string, args ...interface{})
}

type noopLogger struct{}

func (noopLogger) Printf(string, ...interface{}) {}

type Config struct {
	SelfID          string
	Transport       Transport
	HeartbeatPeriod time.Duration
	FailureTimeout  time.Duration
	Logger          Logger

	OnPeerAdded   func(id string)
	OnPeerRemoved func(id string)

	Clock func() time.Time
}

// Discovery tracks active peers and runs the heartbeat loop.
type Discovery struct {
	selfID          string
	transport       Transport
	heartbeatPeriod time.Duration
	failureTimeout  time.Duration
	logger          Logger
	onPeerAdded     func(string)
	onPeerRemoved   func(string)
	clock           func() time.Time

	mu    sync.RWMutex
	peers map[string]*peerState

	stopCh   chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
}

type peerState struct {
	id       string
	lastSeen time.Time
}

func New(cfg Config) *Discovery {
	if cfg.HeartbeatPeriod <= 0 {
		cfg.HeartbeatPeriod = 2 * time.Second
	}
	if cfg.FailureTimeout <= 0 {
		cfg.FailureTimeout = 3 * cfg.HeartbeatPeriod
	}
	if cfg.Logger == nil {
		cfg.Logger = noopLogger{}
	}
	if cfg.Clock == nil {
		cfg.Clock = time.Now
	}
	return &Discovery{
		selfID:          cfg.SelfID,
		transport:       cfg.Transport,
		heartbeatPeriod: cfg.HeartbeatPeriod,
		failureTimeout:  cfg.FailureTimeout,
		logger:          cfg.Logger,
		onPeerAdded:     cfg.OnPeerAdded,
		onPeerRemoved:   cfg.OnPeerRemoved,
		clock:           cfg.Clock,
		peers:           make(map[string]*peerState),
		stopCh:          make(chan struct{}),
	}
}

func (d *Discovery) SelfID() string { return d.selfID }

// Peers returns current known peers (excluding self).
func (d *Discovery) Peers() []string {
	d.mu.RLock()
	out := make([]string, 0, len(d.peers))
	for id := range d.peers {
		if id == d.selfID {
			continue
		}
		out = append(out, id)
	}
	d.mu.RUnlock()
	sort.Strings(out)
	return out
}

func (d *Discovery) HasPeer(id string) bool {
	d.mu.RLock()
	_, ok := d.peers[id]
	d.mu.RUnlock()
	return ok
}

// AddPeer adds a new peer if not already present.
func (d *Discovery) AddPeer(id string) bool {
	if id == "" || id == d.selfID {
		return false
	}
	d.mu.Lock()
	if _, ok := d.peers[id]; ok {
		d.mu.Unlock()
		return false
	}
	d.peers[id] = &peerState{id: id, lastSeen: d.clock()}
	cb := d.onPeerAdded
	d.mu.Unlock()

	d.logger.Printf("peer added: %s", id)
	if cb != nil {
		cb(id)
	}
	return true
}

func (d *Discovery) RemovePeer(id string) bool {
	d.mu.Lock()
	_, ok := d.peers[id]
	if ok {
		delete(d.peers, id)
	}
	cb := d.onPeerRemoved
	d.mu.Unlock()

	if ok {
		d.logger.Printf("peer removed: %s", id)
		if cb != nil {
			cb(id)
		}
	}
	return ok
}

// Touch updates last seen time or adds the peer if unknown.
func (d *Discovery) Touch(id string) {
	if id == "" || id == d.selfID {
		return
	}
	d.mu.Lock()
	if ps, ok := d.peers[id]; ok {
		ps.lastSeen = d.clock()
		d.mu.Unlock()
		return
	}
	d.peers[id] = &peerState{id: id, lastSeen: d.clock()}
	cb := d.onPeerAdded
	d.mu.Unlock()

	d.logger.Printf("peer added: %s", id)
	if cb != nil {
		cb(id)
	}
}

func (d *Discovery) Merge(ids []string) {
	for _, id := range ids {
		d.AddPeer(id)
	}
}

// Join seeds initial peers and merges their peer lists.
func (d *Discovery) Join(ctx context.Context, seeds []string) {
	for _, seed := range seeds {
		if seed == "" || seed == d.selfID {
			continue
		}
		d.AddPeer(seed)
		peers, err := d.transport.Join(ctx, seed, d.selfID)
		if err != nil {
			d.logger.Printf("join %s failed: %v", seed, err)
			continue
		}
		d.Merge(peers)
	}
}

func (d *Discovery) Start(ctx context.Context) {
	d.wg.Add(1)
	go d.loop(ctx)
}

func (d *Discovery) Stop() {
	d.stopOnce.Do(func() { close(d.stopCh) })
	d.wg.Wait()
}

func (d *Discovery) loop(ctx context.Context) {
	defer d.wg.Done()
	ticker := time.NewTicker(d.heartbeatPeriod)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-d.stopCh:
			return
		case <-ticker.C:
			d.tick(ctx)
		}
	}
}

func (d *Discovery) tick(ctx context.Context) {
	d.runHeartbeatRound(ctx)
	d.sweep()
}

func (d *Discovery) runHeartbeatRound(ctx context.Context) {
	peers := d.Peers()
	var wg sync.WaitGroup
	for _, p := range peers {
		wg.Add(1)
		go func(peer string) {
			defer wg.Done()
			hbCtx, cancel := context.WithTimeout(ctx, d.heartbeatPeriod)
			defer cancel()
			merged, err := d.transport.Heartbeat(hbCtx, peer, d.selfID)
			if err != nil {
				d.logger.Printf("heartbeat to %s failed: %v", peer, err)
				return
			}
			d.Touch(peer)
			d.Merge(merged)
		}(p)
	}
	wg.Wait()
}

// sweep removes peers that have not responded within the timeout.
func (d *Discovery) sweep() {
	now := d.clock()
	var toRemove []string
	d.mu.RLock()
	for id, ps := range d.peers {
		if now.Sub(ps.lastSeen) > d.failureTimeout {
			toRemove = append(toRemove, id)
		}
	}
	d.mu.RUnlock()

	for _, id := range toRemove {
		d.RemovePeer(id)
	}
}
