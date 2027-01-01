// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package transport

import "time"

// ---------------------------------------------------------------------------
// Health and status responses
// ---------------------------------------------------------------------------

// HealthResponse is returned by the health check endpoint.
type HealthResponse struct {
	Status             string `json:"status"`
	IsLeader           bool   `json:"is_leader"`
	DiagnosticsDropped uint64 `json:"diagnostics_dropped"`
}

// StatusResponse provides detailed host and shard status information.
type StatusResponse struct {
	NodeID      string `json:"node_id"`
	RaftAddress string `json:"raft_address"`
	IsLeader    bool   `json:"is_leader"`
	LeaderID    uint64 `json:"leader_id"`
	ShardCount  int    `json:"shard_count"`
	IsDraining  bool   `json:"is_draining"`
	Shards      any    `json:"shards"`
}

// PeersResponse contains the peer membership for all loaded shards.
type PeersResponse struct {
	Shards []ShardPeers `json:"shards"`
}

// ShardPeers describes the membership of a single shard.
type ShardPeers struct {
	ShardID  uint64     `json:"shard_id"`
	LeaderID uint64     `json:"leader_id"`
	Peers    []PeerInfo `json:"peers"`
}

// PeerInfo describes a single peer in a shard.
type PeerInfo struct {
	ReplicaID uint64 `json:"replica_id"`
	Address   string `json:"address"`
	IsLeader  bool   `json:"is_leader"`
}

// DrainResponse is returned by the drain endpoint.
type DrainResponse struct {
	Status string `json:"status"`
	Error  string `json:"error,omitempty"`
}

// ---------------------------------------------------------------------------
// KV request/response types
// ---------------------------------------------------------------------------

// KVListResponse is the JSON payload for key listing responses.
type KVListResponse struct {
	Keys []string `json:"keys"`
}

// KVScanResponse is the JSON payload for prefix scan responses
// returning key-value pairs.
type KVScanResponse struct {
	Pairs map[string][]byte `json:"pairs"`
}

// ---------------------------------------------------------------------------
// Membership and snapshot request types
// ---------------------------------------------------------------------------

// AddMemberRequest is the JSON payload for adding a shard member.
type AddMemberRequest struct {
	ShardID   uint64 `json:"shard_id"`
	ReplicaID uint64 `json:"replica_id"`
	Address   string `json:"address"`
	// Identity is the optional operator-supplied Raft member identity; see
	// AdminClient.AddMember.
	Identity string `json:"identity,omitempty"`
}

// RemoveMemberRequest is the JSON payload for removing a shard member.
type RemoveMemberRequest struct {
	ShardID   uint64 `json:"shard_id"`
	ReplicaID uint64 `json:"replica_id"`
}

// PromoteMemberRequest is the JSON payload for promoting a committed
// observer to a voter.
type PromoteMemberRequest struct {
	ShardID   uint64 `json:"shard_id"`
	ReplicaID uint64 `json:"replica_id"`
}

// TransferLeadershipRequest is the JSON payload for handing a shard's
// leadership to a named replica.
type TransferLeadershipRequest struct {
	ShardID   uint64 `json:"shard_id"`
	ReplicaID uint64 `json:"replica_id"`
}

// SnapshotRequest is the JSON payload for requesting a shard snapshot.
type SnapshotRequest struct {
	ShardID uint64 `json:"shard_id"`
}

// MintJoinTokenRequest is the JSON payload for minting a member-side CSR
// join token. TTLSeconds <= 0 uses the server's default TTL (see
// clusterenroll.DefaultJoinTokenTTL). SystemNode records the node the token
// admits as one of the system tenant's own; it needs
// permission.AdminSystemNode as well.
type MintJoinTokenRequest struct {
	NodeID     string `json:"node_id"`
	TTLSeconds int64  `json:"ttl_seconds,omitempty"`
	SystemNode bool   `json:"system_node,omitempty"`
}

// MintJoinTokenResponse is the JSON payload returned by a successful mint.
// Token is returned exactly once; there is no "list minted tokens" read path.
type MintJoinTokenResponse struct {
	Token     string    `json:"token"`
	ExpiresAt time.Time `json:"expires_at"`
}

// AddObserverMemberRequest is the JSON payload for adding a shard member as
// a non-voting observer.
type AddObserverMemberRequest struct {
	ShardID   uint64 `json:"shard_id"`
	ReplicaID uint64 `json:"replica_id"`
	Address   string `json:"address"`
	Identity  string `json:"identity,omitempty"`
}

// PendingJoinRequest is the client-side view of one queued, tokenless
// member-side CSR join request awaiting a decision -- see
// pkg/service.PendingJoinRequest.
type PendingJoinRequest struct {
	ID          string    `json:"id"`
	NodeURI     string    `json:"node_uri,omitempty"`
	ReplicaID   uint64    `json:"replica_id,omitempty"`
	Features    []string  `json:"features,omitempty"`
	SubmittedAt time.Time `json:"submitted_at"`
	ExpiresAt   time.Time `json:"expires_at"`
}

// ApproveJoinRequestRequest is the JSON payload for approving a queued CSR.
// SystemNode is as in MintJoinTokenRequest.
type ApproveJoinRequestRequest struct {
	ID         string `json:"id"`
	NodeID     string `json:"node_id"`
	SystemNode bool   `json:"system_node,omitempty"`
}

// RejectJoinRequestRequest is the JSON payload for rejecting a queued CSR.
type RejectJoinRequestRequest struct {
	ID     string `json:"id"`
	Reason string `json:"reason"`
}

// RetireJoinIdentityRequest is the JSON payload for permanently refusing
// any future admission for a node identity (see
// clusterenroll.RetireJoinIdentity). Reason is an optional, free-text
// operator note carried for audit only.
type RetireJoinIdentityRequest struct {
	NodeID string `json:"node_id"`
	Reason string `json:"reason,omitempty"`
}

// SetSystemNodeRequest is the JSON payload for recording whether an admitted
// node is one of the system tenant's own (see SystemNodeSetter). ReplicaID is
// the node's number in the system shard.
type SetSystemNodeRequest struct {
	ReplicaID  uint64 `json:"replica_id"`
	SystemNode bool   `json:"system_node"`
}

// CapabilitiesResponse describes the compile-time feature set of the QRDB binary.
type CapabilitiesResponse struct {
	Mode string `json:"mode"`

	// WireVersion is the wire protocol revision the node speaks: a
	// monotonic integer bumped only on a breaking wire-schema change,
	// distinct from the release version.
	WireVersion uint32 `json:"wireVersion"`

	KV          bool `json:"kv"`
	MVCC        bool `json:"mvcc"`
	Transaction bool `json:"transaction"`
	Batch       bool `json:"batch"`
	Watch       bool `json:"watch"`
	Lease       bool `json:"lease"`
	Lock        bool `json:"lock"`
	Index       bool `json:"index"`
	Cluster     bool `json:"cluster"`
	Backup      bool `json:"backup"`
	Rebalance   bool `json:"rebalance"`
	TimeSeries  bool `json:"timeSeries"`
	Vector      bool `json:"vector"`
	SQL         bool `json:"sql"`
	MySQL       bool `json:"mysql"`
	PostgreSQL  bool `json:"postgresql"`
	Etcd        bool `json:"etcd"`
	FTS         bool `json:"fts"`

	// RAG reports the RAG pipeline (docs/rag/api.md): a build with vector
	// support whose configuration names at least one embedding provider.
	// A client hides its RAG view when it is false.
	RAG bool `json:"rag"`

	// UnencryptedAtRest lists, when seal is enabled, where the node keeps
	// data on disk outside the barrier's at-rest encryption. Empty otherwise.
	UnencryptedAtRest []string `json:"unencryptedAtRest,omitempty"`

	// ActiveFeatures lists the gated cluster features activated on every
	// member of the server's cluster. A request field that needs a gated
	// feature is sent only when the feature is listed: a server that does
	// not list it would drop the field (docs/rolling-upgrades/engineering.md,
	// Q5).
	ActiveFeatures []string `json:"activeFeatures"`
}

// ---------------------------------------------------------------------------
// Shard management request/response types
// ---------------------------------------------------------------------------

// StartShardRequest is the JSON payload for starting a new Raft shard.
type StartShardRequest struct {
	// ShardID is the unique shard identifier to start.
	ShardID uint64 `json:"shard_id"`

	// ReplicaID is this node's replica identifier within the shard.
	ReplicaID uint64 `json:"replica_id"`

	// Members maps replicaID to Raft network address for initial
	// cluster members. Required for new clusters; empty for joins.
	Members map[uint64]string `json:"members,omitempty"`

	// Join indicates whether this node is joining an existing shard
	// rather than forming a new one.
	Join bool `json:"join"`
}

// StopShardRequest is the JSON payload for stopping a Raft shard.
type StopShardRequest struct {
	ShardID uint64 `json:"shard_id"`
}

// ShardStateResponse describes the Raft state of a single shard.
type ShardStateResponse struct {
	// ShardID is the shard's unique identifier.
	ShardID uint64 `json:"shard_id"`

	// ConfigChangeIndex is the current Raft configuration change index.
	ConfigChangeIndex uint64 `json:"config_change_index"`

	// Term is the current Raft term.
	Term uint64 `json:"term"`

	// LeaderID is the current leader's replica ID. 0 if unknown.
	LeaderID uint64 `json:"leader_id"`

	// HasLeader is true when a leader is known for this shard.
	HasLeader bool `json:"has_leader"`
}

// TopologyResponse describes the full cluster topology as seen from
// a single node.
type TopologyResponse struct {
	// NodeID is the unique host identifier.
	NodeID string `json:"node_id"`

	// RaftAddress is the host's Raft network address.
	RaftAddress string `json:"raft_address"`

	// ShardCount is the number of shards loaded on this host.
	ShardCount int `json:"shard_count"`

	// Shards contains per-shard topology information.
	Shards []ShardInfo `json:"shards"`
}

// FeatureWithdrawal is a cluster feature's decision record after a
// withdrawal.
type FeatureWithdrawal struct {
	// NodeID is the answering node's host ID.
	NodeID string `json:"node_id" yaml:"node_id"`

	// Feature is the withdrawn feature.
	Feature string `json:"feature" yaml:"feature"`

	// Decision is the state of the feature's decision record: "withdrawn".
	Decision string `json:"decision" yaml:"decision"`

	// WithdrawnBy lists the system-shard replicas that withdrew the feature,
	// in the order they did; it names the answering node's replica.
	WithdrawnBy []uint64 `json:"withdrawn_by" yaml:"withdrawn_by"`
}

// FeatureWithdrawRequest is the REST body of POST /admin/features/withdraw.
type FeatureWithdrawRequest struct {
	// Feature names the cluster feature to withdraw.
	Feature string `json:"feature"`
}

// StateHashesResponse is one node's replica state hashes.
type StateHashesResponse struct {
	// NodeID is the answering node's host ID.
	NodeID string `json:"node_id" yaml:"node_id"`

	// Replicas holds one entry per selected replica, ordered by TenantID,
	// then ShardID.
	Replicas []ReplicaStateHash `json:"replicas" yaml:"replicas"`
}

// ReplicaStateHash is the state digest of one replica.
type ReplicaStateHash struct {
	// TenantID is "" for a shard of the node's own (system) host, otherwise
	// the isolated tenant whose host runs the shard.
	TenantID string `json:"tenant_id" yaml:"tenant_id"`

	// ShardID and ReplicaID name the shard and the node's replica of it.
	ShardID   uint64 `json:"shard_id" yaml:"shard_id"`
	ReplicaID uint64 `json:"replica_id" yaml:"replica_id"`

	// AppliedIndex is the applied index the digest was computed at.
	AppliedIndex uint64 `json:"applied_index" yaml:"applied_index"`

	// Records is how many records the digest covers.
	Records uint64 `json:"records" yaml:"records"`

	// Hash is the SHA-256 state digest, 64 lowercase hex digits.
	Hash string `json:"hash" yaml:"hash"`

	// Error is empty on success; otherwise it says why this replica has no
	// digest, and AppliedIndex, Records and Hash are zero.
	Error string `json:"error" yaml:"error"`
}

// ShardInfo describes a single shard's topology including its
// membership and leadership state.
type ShardInfo struct {
	// ShardID is the shard's unique identifier.
	ShardID uint64 `json:"shard_id"`

	// ReplicaID is this node's replica identifier within the shard.
	ReplicaID uint64 `json:"replica_id"`

	// IsLeader is true when this replica is the current leader.
	IsLeader bool `json:"is_leader"`

	// LeaderID is the current leader's replica ID. 0 if unknown.
	LeaderID uint64 `json:"leader_id"`

	// Nodes maps replicaID to Raft network address for all known
	// cluster members.
	Nodes map[uint64]string `json:"nodes"`
}

// ReplicaStatesResponse lists one node's replicas, ordered by shard ID.
// Witnesses hold no state machine and are never listed.
type ReplicaStatesResponse struct {
	// NodeID is the answering node's host identifier.
	NodeID string `json:"node_id"`

	// Replicas holds one entry per replica on the node.
	Replicas []ReplicaState `json:"replicas"`
}

// ReplicaState is one replica's applied index and the hash of its state
// machine taken at that index. Two replicas of a shard at the same applied
// index hold the same state exactly when their hashes are equal; at
// different indexes the hashes say nothing.
type ReplicaState struct {
	// ShardID is the shard the replica belongs to.
	ShardID uint64 `json:"shard_id"`

	// ReplicaID is the replica's identifier within the shard.
	ReplicaID uint64 `json:"replica_id"`

	// AppliedIndex is the last log index the replica's state machine applied.
	AppliedIndex uint64 `json:"applied_index"`

	// Hash is the state-machine hash taken at AppliedIndex.
	Hash uint64 `json:"hash"`
}

// OKResponse is a simple success response.
type OKResponse struct {
	Status string `json:"status"`
}

// ErrorResponse is the REST error body. Code and Metadata carry a
// structured refusal when the server sent one (RequestError.Reason and
// RequestError.Metadata).
type ErrorResponse struct {
	Error string `json:"error"`

	// Code and Metadata are the structured refusal the server sent beside
	// Error, if any -- SEALED for a sealed node's refusal,
	// LEADER_TRANSFER_TIMEOUT for a leadership transfer past its bound;
	// RefusalError rebuilds the typed error the others name. Both are empty
	// otherwise.
	Code     string            `json:"code,omitempty"`
	Metadata map[string]string `json:"metadata,omitempty"`

	// Domain is the google.rpc.ErrorInfo domain of a module method's
	// refusal from outside qrdb's own, which the server leaves out. A Code
	// with a Domain other than RefusalDomain is that domain's reason, never
	// qrdb's: it rebuilds no qrdb error and fills no RequestError.Reason
	// (IsRefusal).
	Domain string `json:"domain,omitempty"`
}

// IsRefusal reports whether Code and Metadata are qrdb's structured
// refusal: the body carries a Code, and names no domain or names
// RefusalDomain. A body with only an error message is no refusal.
func (e *ErrorResponse) IsRefusal() bool {
	return e.Code != "" && (e.Domain == "" || e.Domain == RefusalDomain)
}
