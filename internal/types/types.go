// Package types defines the request/response models shared across components.
package types

// JoinRequest is sent when a node joins the cluster.
type JoinRequest struct {
	ID string `json:"id"`
}

// JoinResponse returns the list of known peers.
type JoinResponse struct {
	Peers []string `json:"peers"`
}

// HeartbeatRequest is sent periodically to peers.
type HeartbeatRequest struct {
	ID string `json:"id"`
}

// HeartbeatResponse returns peer status and known peers.
type HeartbeatResponse struct {
	OK    bool     `json:"ok"`
	Peers []string `json:"peers,omitempty"`
}

// IncrementEvent represents a single counter update with a unique ID.
type IncrementEvent struct {
	OpID     string `json:"op_id"`
	OriginID string `json:"origin_id"`
	Delta    int64  `json:"delta"`
}

// IncrementResponse is returned after an increment request.
type IncrementResponse struct {
	OpID  string `json:"op_id"`
	Value int64  `json:"value"`
}

// CountResponse returns the current counter value.
type CountResponse struct {
	NodeID string `json:"node_id"`
	Value  int64  `json:"value"`
}

// SnapshotResponse contains all events for state sync.
type SnapshotResponse struct {
	Events []IncrementEvent `json:"events"`
	Value  int64            `json:"value"`
}
