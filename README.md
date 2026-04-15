# distcounter — Distributed In-Memory Counter with Service Discovery

A Go-based distributed system where nodes dynamically discover each other
and replicate an in-memory counter with eventual consistency.

Key features:

* Peer discovery with heartbeat-based liveness
* Idempotent replication using unique operation IDs
* Retry with exponential backoff and per-peer queue
* Snapshot-based state sync for new nodes

---

## Quick Start

```bash
make build

# Start nodes
./bin/node --addr=localhost:8081
./bin/node --addr=localhost:8082 --peers=localhost:8081
./bin/node --addr=localhost:8083 --peers=localhost:8082
```

Test:

```bash
curl -X POST http://localhost:8081/increment
curl http://localhost:8081/count
```

---

## Layout

```
.
├── cmd/node/
├── internal/
│   ├── backoff/
│   ├── counter/
│   ├── discovery/
│   ├── transport/
│   └── types/
├── Makefile
└── go.mod
```

---

## Design

The system is designed to achieve eventual consistency using idempotent replication and peer-to-peer communication.

### Service Discovery

* Nodes identify themselves using `host:port`
* Membership maintained via heartbeat + timeout
* Peer lists propagate through heartbeat responses
* New nodes join via seeds and merge peer lists

### Counter

* Stores all applied events (OpID-based deduplication)
* Ensures idempotent updates (no double counting)
* Increment events are broadcast to all peers
* Snapshot API used for fast catch-up

### Replication

* Retries use exponential backoff with jitter
* Failed events are queued per peer
* Background flush retries pending events
* Duplicate events are safely ignored
* Peer-to-peer replication (no central coordinator)

---

## Concurrency

* `sync.RWMutex` for shared state (counter, peers)
* `sync.Mutex` for retry queue
* Background loops use `WaitGroup` + stop channels
* Race-safe (`go test -race`)

---

## API

All endpoints are JSON over HTTP.

| Method | Path                   | Purpose                  |
| ------ | ---------------------- | ------------------------ |
| POST   | `/discovery/join`      | Join the cluster         |
| POST   | `/discovery/heartbeat` | Liveness + peer exchange |
| GET    | `/discovery/peers`     | View peers               |
| POST   | `/increment`           | Increment counter        |
| GET    | `/count`               | Read value               |
| POST   | `/replicate`           | Internal replication     |
| GET    | `/counter/snapshot`    | State sync               |
| GET    | `/healthz`             | Health check             |

---

## Running

```bash
go build -o bin/node ./cmd/node
```

Run cluster:

```bash
./bin/node --addr=localhost:8081
./bin/node --addr=localhost:8082 --peers=localhost:8081
./bin/node --addr=localhost:8083 --peers=localhost:8082
```

---

## Tests

```bash
go test ./...
go test -race ./...
go test ./internal/... -cover
```

### Coverage includes:

* Retry + backoff behavior
* Counter deduplication & concurrency
* Replication retry and queue logic
* Discovery heartbeat and failure handling
* HTTP handlers (success + error cases)
* End-to-end cluster behavior

---

## Design Considerations

### Network Partitions

* Retries handle transient failures
* Failed events are queued and retried
* Deduplication prevents double counting
* System converges after recovery

### Limitations

* In-memory only (no persistence)
* Origin node responsible for delivery
* Event log grows over time
* Full snapshot transfer (not incremental)
* O(N²) heartbeat scaling
* No authentication

---

## Why this design?

* Simple and easy to reason about
* Fully distributed (no central node)
* Idempotent → safe under retries
* Eventual consistency with minimal complexity
