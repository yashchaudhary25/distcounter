package counter

import (
	"context"
	"sync"
	"time"

	"distcounter/internal/backoff"
	"distcounter/internal/types"
)

// ReplicationTransport sends an increment event to a peer.
type ReplicationTransport interface {
	Replicate(ctx context.Context, peer string, ev types.IncrementEvent) error
}

// PeerProvider returns the current list of peers.
type PeerProvider interface {
	Peers() []string
}

// Logger is the minimal logging interface used here.
type Logger interface {
	Printf(format string, args ...interface{})
}

type noopLogger struct{}

func (noopLogger) Printf(string, ...interface{}) {}

type ReplicatorConfig struct {
	Transport   ReplicationTransport
	Peers       PeerProvider
	Logger      Logger
	FlushPeriod time.Duration
	Backoff     *backoff.Exponential
	SendTimeout time.Duration
}

// Replicator broadcasts events and retries failed deliveries.
type Replicator struct {
	transport   ReplicationTransport
	peers       PeerProvider
	logger      Logger
	flushPeriod time.Duration
	backoff     *backoff.Exponential
	sendTimeout time.Duration

	mu      sync.Mutex
	pending map[string]map[string]types.IncrementEvent // peer -> opID -> event

	stopCh   chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
}

func NewReplicator(cfg ReplicatorConfig) *Replicator {
	if cfg.FlushPeriod <= 0 {
		cfg.FlushPeriod = 2 * time.Second
	}
	if cfg.SendTimeout <= 0 {
		cfg.SendTimeout = 2 * time.Second
	}
	if cfg.Backoff == nil {
		cfg.Backoff = backoff.Default()
	}
	if cfg.Logger == nil {
		cfg.Logger = noopLogger{}
	}
	return &Replicator{
		transport:   cfg.Transport,
		peers:       cfg.Peers,
		logger:      cfg.Logger,
		flushPeriod: cfg.FlushPeriod,
		backoff:     cfg.Backoff,
		sendTimeout: cfg.SendTimeout,
		pending:     make(map[string]map[string]types.IncrementEvent),
		stopCh:      make(chan struct{}),
	}
}

// Start runs the background flush loop.
func (r *Replicator) Start() {
	r.wg.Add(1)
	go r.flushLoop()
}

// Stop stops the flush loop.
func (r *Replicator) Stop() {
	r.stopOnce.Do(func() { close(r.stopCh) })
	r.wg.Wait()
}

// Broadcast sends an event to all current peers.
// Failed sends are added to the retry queue.
func (r *Replicator) Broadcast(ctx context.Context, ev types.IncrementEvent) {
	peers := r.peers.Peers()
	if len(peers) == 0 {
		return
	}
	var wg sync.WaitGroup
	for _, p := range peers {
		wg.Add(1)
		go func(peer string) {
			defer wg.Done()
			r.sendWithRetry(ctx, peer, ev)
		}(p)
	}
	wg.Wait()
}

func (r *Replicator) sendWithRetry(ctx context.Context, peer string, ev types.IncrementEvent) {
	err := r.backoff.Retry(ctx, func() error {
		callCtx, cancel := context.WithTimeout(ctx, r.sendTimeout)
		defer cancel()
		return r.transport.Replicate(callCtx, peer, ev)
	})
	if err == nil {
		return
	}
	r.logger.Printf("replicate to %s failed, queueing op %s: %v", peer, ev.OpID, err)
	r.enqueue(peer, ev)
}

func (r *Replicator) enqueue(peer string, ev types.IncrementEvent) {
	r.mu.Lock()
	defer r.mu.Unlock()
	m, ok := r.pending[peer]
	if !ok {
		m = make(map[string]types.IncrementEvent)
		r.pending[peer] = m
	}
	m[ev.OpID] = ev
}

func (r *Replicator) flushLoop() {
	defer r.wg.Done()
	ticker := time.NewTicker(r.flushPeriod)
	defer ticker.Stop()
	for {
		select {
		case <-r.stopCh:
			return
		case <-ticker.C:
			r.Flush(context.Background())
		}
	}
}

// Flush retries queued events for currently active peers.
func (r *Replicator) Flush(ctx context.Context) {
	live := make(map[string]struct{})
	for _, p := range r.peers.Peers() {
		live[p] = struct{}{}
	}

	type job struct {
		peer   string
		events []types.IncrementEvent
	}

	var jobs []job
	r.mu.Lock()
	for peer, m := range r.pending {
		if _, ok := live[peer]; !ok {
			delete(r.pending, peer)
			continue
		}
		list := make([]types.IncrementEvent, 0, len(m))
		for _, ev := range m {
			list = append(list, ev)
		}
		jobs = append(jobs, job{peer: peer, events: list})
	}
	r.mu.Unlock()

	for _, j := range jobs {
		for _, ev := range j.events {
			callCtx, cancel := context.WithTimeout(ctx, r.sendTimeout)
			err := r.transport.Replicate(callCtx, j.peer, ev)
			cancel()
			if err != nil {
				r.logger.Printf("flush to %s op %s failed: %v", j.peer, ev.OpID, err)
				continue
			}
			r.mu.Lock()
			if pend, ok := r.pending[j.peer]; ok {
				delete(pend, ev.OpID)
				if len(pend) == 0 {
					delete(r.pending, j.peer)
				}
			}
			r.mu.Unlock()
		}
	}
}

func (r *Replicator) PendingCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	total := 0
	for _, m := range r.pending {
		total += len(m)
	}
	return total
}

func (r *Replicator) PendingForPeer(peer string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.pending[peer])
}
