// Package main starts a distributed counter node.
// Initial peers can be passed through --peers, and other nodes are discovered at runtime.
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"

	"distcounter/internal/counter"
	"distcounter/internal/discovery"
	"distcounter/internal/transport"
	"distcounter/internal/types"
)

func main() {
	addr := flag.String("addr", "localhost:8080", "listen address host:port (also node id)")
	peersFlag := flag.String("peers", "", "comma-separated list of seed peers (host:port)")
	heartbeat := flag.Duration("heartbeat", 2*time.Second, "heartbeat interval")
	failureTimeout := flag.Duration("failure-timeout", 6*time.Second, "peer failure timeout")
	flushPeriod := flag.Duration("flush", 2*time.Second, "replicator flush interval")
	requestTimeout := flag.Duration("request-timeout", 2*time.Second, "per-request timeout")
	flag.Parse()

	logger := log.New(os.Stdout, "[node "+*addr+"] ", log.LstdFlags|log.Lmicroseconds)

	if err := run(*addr, *peersFlag, *heartbeat, *failureTimeout, *flushPeriod, *requestTimeout, logger); err != nil {
		logger.Fatalf("fatal: %v", err)
	}
}

// run initializes the node and manages its lifecycle.
func run(addr, peersFlag string, heartbeat, failureTimeout, flushPeriod, requestTimeout time.Duration, logger *log.Logger) error {
	selfID := addr
	client := transport.NewClient(requestTimeout)

	disc := discovery.New(discovery.Config{
		SelfID:          selfID,
		Transport:       client,
		HeartbeatPeriod: heartbeat,
		FailureTimeout:  failureTimeout,
		Logger:          logger,
	})

	cnt := counter.New()
	repl := counter.NewReplicator(counter.ReplicatorConfig{
		Transport:   client,
		Peers:       disc,
		Logger:      logger,
		FlushPeriod: flushPeriod,
		SendTimeout: requestTimeout,
	})

	handler := &transport.Handler{
		SelfID: selfID,
		OnJoin: func(peerID string) []string {
			disc.AddPeer(peerID)
			return appendSelf(disc.Peers(), selfID)
		},
		OnHeartbeat: func(peerID string) []string {
			disc.Touch(peerID)
			return appendSelf(disc.Peers(), selfID)
		},
		OnGetPeers: func() []string {
			return appendSelf(disc.Peers(), selfID)
		},
		OnIncrement: func(ctx context.Context) (int64, string, error) {
			ev := types.IncrementEvent{
				OpID:     uuid.NewString(),
				OriginID: selfID,
				Delta:    1,
			}
			value, _ := cnt.Apply(ev)
			// Replication is triggered asynchronously so the request can return without waiting.
			go repl.Broadcast(context.Background(), ev)
			return value, ev.OpID, nil
		},
		OnReplicate: func(_ context.Context, ev types.IncrementEvent) error {
			cnt.Apply(ev)
			return nil
		},
		OnGetCount:    cnt.Value,
		OnGetSnapshot: cnt.Snapshot,
	}

	server := transport.NewServer(addr, handler)
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	serverErr := make(chan error, 1)
	go func() {
		logger.Printf("listening on %s", addr)
		if err := server.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErr <- err
		}
	}()

	// Start with the provided seed peers and try to sync the current counter state from one of them.
	seeds := parsePeers(peersFlag)
	disc.Join(ctx, seeds)
	pullSnapshot(ctx, client, seeds, cnt, logger)

	disc.Start(ctx)
	repl.Start()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)

	select {
	case err := <-serverErr:
		return err
	case s := <-sig:
		logger.Printf("received %s, shutting down", s)
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	disc.Stop()
	repl.Stop()
	return server.Shutdown(shutdownCtx)
}

// parsePeers converts the comma-separated peer list into a clean slice.
func parsePeers(flag string) []string {
	if flag == "" {
		return nil
	}
	parts := strings.Split(flag, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// appendSelf adds the current node to the returned peer list.
func appendSelf(peers []string, selfID string) []string {
	out := make([]string, 0, len(peers)+1)
	out = append(out, peers...)
	out = append(out, selfID)
	return out
}

// pullSnapshot tries the seed peers one by one and merges the first successful snapshot.
func pullSnapshot(ctx context.Context, client *transport.Client, seeds []string, cnt *counter.Counter, logger *log.Logger) {
	for _, seed := range seeds {
		snap, err := client.Snapshot(ctx, seed)
		if err != nil {
			logger.Printf("snapshot from %s failed: %v", seed, err)
			continue
		}
		added := cnt.Merge(snap)
		logger.Printf("merged snapshot from %s: %d new events (value=%d)", seed, added, cnt.Value())
		return
	}
}
