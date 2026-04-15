// Package transport exposes the discovery and counter APIs over HTTP.
package transport

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"time"

	"distcounter/internal/types"
)

// Handler groups the callbacks used by the HTTP layer.
type Handler struct {
	SelfID string

	OnJoin        func(peerID string) []string
	OnHeartbeat   func(peerID string) []string
	OnGetPeers    func() []string
	OnIncrement   func(ctx context.Context) (value int64, opID string, err error)
	OnReplicate   func(ctx context.Context, ev types.IncrementEvent) error
	OnGetCount    func() int64
	OnGetSnapshot func() []types.IncrementEvent
}

// Server exposes the cluster endpoints over HTTP.
type Server struct {
	addr    string
	handler *Handler
	server  *http.Server
}

func NewServer(addr string, h *Handler) *Server {
	s := &Server{addr: addr, handler: h}
	mux := http.NewServeMux()
	mux.HandleFunc("/discovery/join", h.handleJoin)
	mux.HandleFunc("/discovery/heartbeat", h.handleHeartbeat)
	mux.HandleFunc("/discovery/peers", h.handlePeers)
	mux.HandleFunc("/increment", h.handleIncrement)
	mux.HandleFunc("/count", h.handleCount)
	mux.HandleFunc("/replicate", h.handleReplicate)
	mux.HandleFunc("/counter/snapshot", h.handleSnapshot)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	s.server = &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	return s
}

func (s *Server) Addr() string { return s.addr }

func (s *Server) ListenAndServe() error { return s.server.ListenAndServe() }

func (s *Server) Serve(ln net.Listener) error { return s.server.Serve(ln) }

func (s *Server) Shutdown(ctx context.Context) error { return s.server.Shutdown(ctx) }

func (h *Handler) handleJoin(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req types.JoinRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "bad json", http.StatusBadRequest)
		return
	}
	if req.ID == "" {
		http.Error(w, "missing id", http.StatusBadRequest)
		return
	}
	peers := h.OnJoin(req.ID)
	writeJSON(w, http.StatusOK, types.JoinResponse{Peers: peers})
}

func (h *Handler) handleHeartbeat(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req types.HeartbeatRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "bad json", http.StatusBadRequest)
		return
	}
	if req.ID == "" {
		http.Error(w, "missing id", http.StatusBadRequest)
		return
	}
	peers := h.OnHeartbeat(req.ID)
	writeJSON(w, http.StatusOK, types.HeartbeatResponse{OK: true, Peers: peers})
}

func (h *Handler) handlePeers(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	writeJSON(w, http.StatusOK, types.JoinResponse{Peers: h.OnGetPeers()})
}

func (h *Handler) handleIncrement(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	value, opID, err := h.OnIncrement(r.Context())
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, types.IncrementResponse{OpID: opID, Value: value})
}

func (h *Handler) handleCount(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	writeJSON(w, http.StatusOK, types.CountResponse{NodeID: h.SelfID, Value: h.OnGetCount()})
}

func (h *Handler) handleReplicate(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var ev types.IncrementEvent
	if err := json.NewDecoder(r.Body).Decode(&ev); err != nil {
		http.Error(w, "bad json", http.StatusBadRequest)
		return
	}
	if ev.OpID == "" {
		http.Error(w, "missing op_id", http.StatusBadRequest)
		return
	}
	if err := h.OnReplicate(r.Context(), ev); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (h *Handler) handleSnapshot(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	events := h.OnGetSnapshot()
	var total int64
	for _, ev := range events {
		total += ev.Delta
	}
	writeJSON(w, http.StatusOK, types.SnapshotResponse{Events: events, Value: total})
}

func writeJSON(w http.ResponseWriter, status int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// Client sends HTTP requests using the cluster protocol.
type Client struct {
	httpClient *http.Client
	scheme     string
}

func NewClient(timeout time.Duration) *Client {
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	return &Client{
		httpClient: &http.Client{Timeout: timeout},
		scheme:     "http",
	}
}

// NewClientWithHTTP lets tests inject a custom http.Client.
func NewClientWithHTTP(hc *http.Client) *Client {
	return &Client{httpClient: hc, scheme: "http"}
}

func (c *Client) url(peer, path string) string {
	return fmt.Sprintf("%s://%s%s", c.scheme, peer, path)
}

func (c *Client) Join(ctx context.Context, peer, selfID string) ([]string, error) {
	var resp types.JoinResponse
	if err := c.post(ctx, peer, "/discovery/join", types.JoinRequest{ID: selfID}, &resp); err != nil {
		return nil, err
	}
	return resp.Peers, nil
}

func (c *Client) Heartbeat(ctx context.Context, peer, selfID string) ([]string, error) {
	var resp types.HeartbeatResponse
	if err := c.post(ctx, peer, "/discovery/heartbeat", types.HeartbeatRequest{ID: selfID}, &resp); err != nil {
		return nil, err
	}
	if !resp.OK {
		return nil, errors.New("heartbeat: peer reported not ok")
	}
	return resp.Peers, nil
}

func (c *Client) Replicate(ctx context.Context, peer string, ev types.IncrementEvent) error {
	return c.post(ctx, peer, "/replicate", ev, nil)
}

func (c *Client) Snapshot(ctx context.Context, peer string) ([]types.IncrementEvent, error) {
	var resp types.SnapshotResponse
	if err := c.get(ctx, peer, "/counter/snapshot", &resp); err != nil {
		return nil, err
	}
	return resp.Events, nil
}

func (c *Client) Count(ctx context.Context, peer string) (int64, error) {
	var resp types.CountResponse
	if err := c.get(ctx, peer, "/count", &resp); err != nil {
		return 0, err
	}
	return resp.Value, nil
}

func (c *Client) Increment(ctx context.Context, peer string) (types.IncrementResponse, error) {
	var resp types.IncrementResponse
	err := c.post(ctx, peer, "/increment", struct{}{}, &resp)
	return resp, err
}

func (c *Client) post(ctx context.Context, peer, path string, in, out interface{}) error {
	body, err := json.Marshal(in)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url(peer, path), bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	return c.do(req, out)
}

func (c *Client) get(ctx context.Context, peer, path string, out interface{}) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.url(peer, path), nil)
	if err != nil {
		return err
	}
	return c.do(req, out)
}

func (c *Client) do(req *http.Request, out interface{}) error {
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("status %d: %s", resp.StatusCode, string(b))
	}
	if out == nil {
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil
	}
	return json.NewDecoder(resp.Body).Decode(out)
}
