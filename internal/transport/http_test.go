package transport

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"distcounter/internal/types"
)

// fixture holds a handler with test-controlled callbacks and state.
type fixture struct {
	handler *Handler

	joinCalls      int32
	heartbeatCalls int32
	incrementCalls int32
	replicateCalls int32
	snapshotCalls  int32

	mu          sync.Mutex
	joined      []string
	heartbeats  []string
	replicated  []types.IncrementEvent
	incError    error
	replError   error
	counter     int64
	nextOpID    string
	snapshotOut []types.IncrementEvent
	peers       []string
}

func newFixture() *fixture {
	f := &fixture{nextOpID: "op-x"}
	f.handler = &Handler{
		SelfID: "self:1",
		OnJoin: func(peerID string) []string {
			atomic.AddInt32(&f.joinCalls, 1)
			f.mu.Lock()
			f.joined = append(f.joined, peerID)
			f.mu.Unlock()
			return f.peers
		},
		OnHeartbeat: func(peerID string) []string {
			atomic.AddInt32(&f.heartbeatCalls, 1)
			f.mu.Lock()
			f.heartbeats = append(f.heartbeats, peerID)
			f.mu.Unlock()
			return f.peers
		},
		OnGetPeers: func() []string { return f.peers },
		OnIncrement: func(context.Context) (int64, string, error) {
			atomic.AddInt32(&f.incrementCalls, 1)
			if f.incError != nil {
				return 0, "", f.incError
			}
			f.counter++
			return f.counter, f.nextOpID, nil
		},
		OnReplicate: func(_ context.Context, ev types.IncrementEvent) error {
			atomic.AddInt32(&f.replicateCalls, 1)
			if f.replError != nil {
				return f.replError
			}
			f.mu.Lock()
			f.replicated = append(f.replicated, ev)
			f.mu.Unlock()
			return nil
		},
		OnGetCount:    func() int64 { return f.counter },
		OnGetSnapshot: func() []types.IncrementEvent { atomic.AddInt32(&f.snapshotCalls, 1); return f.snapshotOut },
	}
	return f
}

// startTestServer creates an httptest server and client for handler tests.
func startTestServer(t *testing.T, h *Handler) (*Client, string, func()) {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/discovery/join", h.handleJoin)
	mux.HandleFunc("/discovery/heartbeat", h.handleHeartbeat)
	mux.HandleFunc("/discovery/peers", h.handlePeers)
	mux.HandleFunc("/increment", h.handleIncrement)
	mux.HandleFunc("/count", h.handleCount)
	mux.HandleFunc("/replicate", h.handleReplicate)
	mux.HandleFunc("/counter/snapshot", h.handleSnapshot)

	ts := httptest.NewServer(mux)
	peerAddr := strings.TrimPrefix(ts.URL, "http://")
	client := NewClientWithHTTP(ts.Client())
	return client, peerAddr, ts.Close
}

func TestHandleJoin_WritesPeers(t *testing.T) {
	f := newFixture()
	f.peers = []string{"peer:a", "peer:b"}
	client, addr, cleanup := startTestServer(t, f.handler)
	defer cleanup()

	peers, err := client.Join(context.Background(), addr, "newbie:1")
	require.NoError(t, err)
	assert.Equal(t, []string{"peer:a", "peer:b"}, peers)
	assert.Equal(t, int32(1), atomic.LoadInt32(&f.joinCalls))
	assert.Equal(t, []string{"newbie:1"}, f.joined)
}

func TestHandleJoin_MethodNotAllowed(t *testing.T) {
	f := newFixture()
	client, addr, cleanup := startTestServer(t, f.handler)
	defer cleanup()

	resp, err := client.httpClient.Get(client.url(addr, "/discovery/join"))
	require.NoError(t, err)
	defer resp.Body.Close()
	assert.Equal(t, http.StatusMethodNotAllowed, resp.StatusCode)
}

func TestHandleJoin_BadJSON(t *testing.T) {
	f := newFixture()
	client, addr, cleanup := startTestServer(t, f.handler)
	defer cleanup()

	req, _ := http.NewRequest(http.MethodPost, client.url(addr, "/discovery/join"), bytes.NewBufferString("{not json"))
	resp, err := client.httpClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	assert.Equal(t, http.StatusBadRequest, resp.StatusCode)
}

func TestHandleJoin_MissingID(t *testing.T) {
	f := newFixture()
	client, addr, cleanup := startTestServer(t, f.handler)
	defer cleanup()

	body, _ := json.Marshal(types.JoinRequest{})
	req, _ := http.NewRequest(http.MethodPost, client.url(addr, "/discovery/join"), bytes.NewBuffer(body))
	resp, err := client.httpClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	assert.Equal(t, http.StatusBadRequest, resp.StatusCode)
}

func TestHandleHeartbeat_Works(t *testing.T) {
	f := newFixture()
	f.peers = []string{"peer:a"}
	client, addr, cleanup := startTestServer(t, f.handler)
	defer cleanup()

	peers, err := client.Heartbeat(context.Background(), addr, "node:2")
	require.NoError(t, err)
	assert.Equal(t, []string{"peer:a"}, peers)
	assert.Equal(t, []string{"node:2"}, f.heartbeats)
}

func TestHandleHeartbeat_MethodAndBodyErrors(t *testing.T) {
	f := newFixture()
	client, addr, cleanup := startTestServer(t, f.handler)
	defer cleanup()

	resp, err := client.httpClient.Get(client.url(addr, "/discovery/heartbeat"))
	require.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, http.StatusMethodNotAllowed, resp.StatusCode)

	req, _ := http.NewRequest(http.MethodPost, client.url(addr, "/discovery/heartbeat"), bytes.NewBufferString("nope"))
	resp, err = client.httpClient.Do(req)
	require.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, http.StatusBadRequest, resp.StatusCode)

	body, _ := json.Marshal(types.HeartbeatRequest{})
	req, _ = http.NewRequest(http.MethodPost, client.url(addr, "/discovery/heartbeat"), bytes.NewBuffer(body))
	resp, err = client.httpClient.Do(req)
	require.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, http.StatusBadRequest, resp.StatusCode)
}

func TestHandlePeers_GetOnly(t *testing.T) {
	f := newFixture()
	f.peers = []string{"a", "b"}
	client, addr, cleanup := startTestServer(t, f.handler)
	defer cleanup()

	req, _ := http.NewRequest(http.MethodGet, client.url(addr, "/discovery/peers"), nil)
	resp, err := client.httpClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	var out types.JoinResponse
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&out))
	assert.Equal(t, []string{"a", "b"}, out.Peers)

	resp, err = client.httpClient.Post(client.url(addr, "/discovery/peers"), "application/json", nil)
	require.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, http.StatusMethodNotAllowed, resp.StatusCode)
}

func TestHandleIncrement_ReturnsValueAndOpID(t *testing.T) {
	f := newFixture()
	f.nextOpID = "op-42"
	client, addr, cleanup := startTestServer(t, f.handler)
	defer cleanup()

	resp, err := client.Increment(context.Background(), addr)
	require.NoError(t, err)
	assert.Equal(t, "op-42", resp.OpID)
	assert.EqualValues(t, 1, resp.Value)
}

func TestHandleIncrement_MethodAndError(t *testing.T) {
	f := newFixture()
	client, addr, cleanup := startTestServer(t, f.handler)
	defer cleanup()

	req, _ := http.NewRequest(http.MethodGet, client.url(addr, "/increment"), nil)
	resp, err := client.httpClient.Do(req)
	require.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, http.StatusMethodNotAllowed, resp.StatusCode)

	f.incError = errors.New("kaboom")
	_, err = client.Increment(context.Background(), addr)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "status 500")
}

func TestHandleCount_ReturnsValue(t *testing.T) {
	f := newFixture()
	f.counter = 7
	client, addr, cleanup := startTestServer(t, f.handler)
	defer cleanup()

	v, err := client.Count(context.Background(), addr)
	require.NoError(t, err)
	assert.EqualValues(t, 7, v)

	resp, err := client.httpClient.Post(client.url(addr, "/count"), "application/json", nil)
	require.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, http.StatusMethodNotAllowed, resp.StatusCode)
}

func TestHandleReplicate_AppliesAndErrors(t *testing.T) {
	f := newFixture()
	client, addr, cleanup := startTestServer(t, f.handler)
	defer cleanup()

	ev := types.IncrementEvent{OpID: "op-1", OriginID: "n", Delta: 1}
	err := client.Replicate(context.Background(), addr, ev)
	require.NoError(t, err)
	require.Len(t, f.replicated, 1)
	assert.Equal(t, "op-1", f.replicated[0].OpID)

	req, _ := http.NewRequest(http.MethodGet, client.url(addr, "/replicate"), nil)
	resp, err := client.httpClient.Do(req)
	require.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, http.StatusMethodNotAllowed, resp.StatusCode)

	req, _ = http.NewRequest(http.MethodPost, client.url(addr, "/replicate"), bytes.NewBufferString("{"))
	resp, err = client.httpClient.Do(req)
	require.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, http.StatusBadRequest, resp.StatusCode)

	body, _ := json.Marshal(types.IncrementEvent{Delta: 1})
	req, _ = http.NewRequest(http.MethodPost, client.url(addr, "/replicate"), bytes.NewBuffer(body))
	resp, err = client.httpClient.Do(req)
	require.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, http.StatusBadRequest, resp.StatusCode)

	f.replError = errors.New("nope")
	err = client.Replicate(context.Background(), addr, types.IncrementEvent{OpID: "op-2", Delta: 1})
	require.Error(t, err)
}

func TestHandleSnapshot_ReturnsEvents(t *testing.T) {
	f := newFixture()
	f.snapshotOut = []types.IncrementEvent{
		{OpID: "a", Delta: 1},
		{OpID: "b", Delta: 2},
	}
	client, addr, cleanup := startTestServer(t, f.handler)
	defer cleanup()

	events, err := client.Snapshot(context.Background(), addr)
	require.NoError(t, err)
	assert.Len(t, events, 2)

	resp, err := client.httpClient.Post(client.url(addr, "/counter/snapshot"), "application/json", nil)
	require.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, http.StatusMethodNotAllowed, resp.StatusCode)
}

func TestServer_HealthzAndShutdown(t *testing.T) {
	h := newFixture().handler
	server := NewServer("127.0.0.1:0", h)
	assert.Equal(t, "127.0.0.1:0", server.Addr())

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	errCh := make(chan error, 1)
	go func() { errCh <- server.Serve(ln) }()

	url := "http://" + ln.Addr().String() + "/healthz"
	resp, err := http.Get(url)
	require.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, http.StatusOK, resp.StatusCode)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	require.NoError(t, server.Shutdown(ctx))
	err = <-errCh
	assert.ErrorIs(t, err, http.ErrServerClosed)
}

func TestServer_ListenAndServeFailsOnBadAddr(t *testing.T) {
	h := newFixture().handler
	server := NewServer("0.0.0.0:-1", h)
	err := server.ListenAndServe()
	require.Error(t, err)
}

func TestClient_NewClientDefaults(t *testing.T) {
	c := NewClient(0)
	assert.NotNil(t, c.httpClient)
	assert.Equal(t, "http", c.scheme)
}

func TestClient_HeartbeatNotOK(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(types.HeartbeatResponse{OK: false})
	}))
	defer srv.Close()

	client := NewClientWithHTTP(srv.Client())
	_, err := client.Heartbeat(context.Background(), strings.TrimPrefix(srv.URL, "http://"), "me")
	require.Error(t, err)
}

func TestClient_DoFailsOnBadURL(t *testing.T) {
	c := NewClient(time.Second)
	_, err := c.Join(context.Background(), "\x7fbad host", "me")
	require.Error(t, err)
}

func TestClient_DoErrorOnClosedServer(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	addr := strings.TrimPrefix(srv.URL, "http://")
	srv.Close()

	c := NewClientWithHTTP(&http.Client{Timeout: 100 * time.Millisecond})
	_, err := c.Join(context.Background(), addr, "me")
	require.Error(t, err)
}

func TestClient_DoHandlesNonOKStatus(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "gone", http.StatusGone)
	}))
	defer srv.Close()

	c := NewClientWithHTTP(srv.Client())
	_, err := c.Count(context.Background(), strings.TrimPrefix(srv.URL, "http://"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "status 410")
}

func TestClient_DoReadsBodyEvenWhenOutNil(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	defer srv.Close()

	c := NewClientWithHTTP(srv.Client())
	err := c.Replicate(context.Background(), strings.TrimPrefix(srv.URL, "http://"),
		types.IncrementEvent{OpID: "x", Delta: 1})
	require.NoError(t, err)
}
