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

import (
	"context"
	"io"
	"math"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// DefaultClientMaxRecvMessageBytes is the response size the gRPC and Unix
// transports' clients accept, overriding grpc-go's own CLIENT-side default
// (4 MiB) -- a limit unrelated to, and unaffected by, the server's pre-auth
// MaxRecvMsgSize (go-qrdb#576 bounds what an unauthenticated peer can force
// the SERVER to allocate on receive; it says nothing about a response the
// server itself chooses to send, such as a `kv range`/`scan` whose matches
// exceed 4 MiB). It matches grpc-go's own SERVER-side MaxSendMsgSize default
// (math.MaxInt32), so a client built on either transport never truncates a
// response its server was willing to send, consistent with REST and QUIC
// having no response-size cap of their own.
const DefaultClientMaxRecvMessageBytes = math.MaxInt32

// ---------------------------------------------------------------------------
// Basic KV operations
// ---------------------------------------------------------------------------

// KVClient provides data-plane key-value operations.
type KVClient interface {
	// Put stores a key-value pair through Raft consensus. Optional
	// WriteOption controls the durability guarantee (default: Sync).
	Put(ctx context.Context, key string, value []byte, opts ...WriteOption) error

	// Get retrieves a value by key. Optional ReadOption controls the
	// consistency level (default: Linearizable).
	// Returns KeyNotFoundError when the key does not exist.
	Get(ctx context.Context, key string, opts ...ReadOption) ([]byte, error)

	// Delete removes a key through Raft consensus. Optional WriteOption
	// controls the durability guarantee (default: Sync).
	Delete(ctx context.Context, key string, opts ...WriteOption) error

	// List returns sorted keys matching the given prefix. Optional
	// ReadOption controls the consistency level (default: Linearizable).
	// An empty prefix returns all keys.
	List(ctx context.Context, prefix string, opts ...ReadOption) ([]string, error)

	// Scan returns all key-value pairs matching the given prefix.
	// Optional ReadOption controls the consistency level
	// (default: Linearizable).
	Scan(ctx context.Context, prefix string, opts ...ReadOption) (map[string][]byte, error)

	// Exists checks whether a key exists without retrieving the value.
	// Optional ReadOption controls the consistency level
	// (default: Linearizable).
	// Returns false with nil error when the key does not exist.
	Exists(ctx context.Context, key string, opts ...ReadOption) (bool, error)
}

// GuardedKVClient is a KVClient that also carries the single-key guarded write
// verbs — the conditional writes that arbitrate a cross-process race in one
// round trip rather than a read-then-write a second writer can slip between.
//
// It is a CAPABILITY interface, deliberately separate from KVClient, because a
// transport can only offer these once its wire contract carries them: the
// embedded transport delegates straight to the service and implements this
// today, while a remote transport implements it only when its protocol gains
// the verbs. A consumer detects the capability with a type assertion —
// `gv, ok := client.(GuardedKVClient)` — and MUST NOT assume a plain KVClient
// has it; that is what keeps a wrapper from promoting a guarded surface a
// transport cannot actually honour (go-qrdb#119).
type GuardedKVClient interface {
	KVClient

	// PutIfAbsent atomically stores value under key only when key is absent,
	// returning whether it stored. It is the acquire half of a claim: the
	// condition is evaluated in the state machine, so replicas cannot diverge
	// and two proposers cannot both win.
	//
	// It takes no WriteOption: a conditional write must be linearizable to mean
	// anything, so it is always synchronous — a relaxed-durability guarded write
	// would be a guarantee it cannot keep.
	PutIfAbsent(ctx context.Context, key string, value []byte) (stored bool, err error)

	// CompareAndDelete atomically removes key only when its stored value still
	// equals expected, returning whether it deleted. It is the release half of
	// PutIfAbsent: an unguarded delete could un-decide what the guarded put
	// decided. Synchronous for the same reason as PutIfAbsent.
	CompareAndDelete(ctx context.Context, key string, expected []byte) (deleted bool, err error)

	// CompareAndSwap atomically replaces key's value with next only when its
	// stored value still equals expected, returning whether it replaced. An
	// absent key is left absent — a swap is not a create, which is what keeps
	// the three verbs distinct: PutIfAbsent creates, CompareAndSwap edits,
	// CompareAndDelete removes.
	//
	// It completes the guarded set at the transport boundary. service.KVServicer
	// has carried all three since go-qrdb#56, but only two reached this
	// interface in go-qrdb#119, so a consumer holding the capability could
	// arbitrate a create and a release and had to fall back to read-then-write
	// for the edit — reintroducing exactly the window the capability exists to
	// close. Synchronous for the same reason as the other two.
	CompareAndSwap(ctx context.Context, key string, expected, next []byte) (swapped bool, err error)
}

// ---------------------------------------------------------------------------
// Admin operations
// ---------------------------------------------------------------------------

// AdminClient provides control-plane cluster management operations.
type AdminClient interface {
	// Health returns the health status of the QRDB node.
	Health(ctx context.Context) (*HealthResponse, error)

	// Status returns detailed status information about the node
	// and all loaded shards.
	Status(ctx context.Context) (*StatusResponse, error)

	// Peers returns the peer membership for all loaded shards.
	Peers(ctx context.Context) (*PeersResponse, error)

	// AddMember adds a new replica to the specified shard. identity is the
	// replica's Raft member identity (spki:<sha256-hex>, as printed by
	// `qrdbd node-identity --cert`), or "" to use the identity the cluster
	// has already committed for the replica or its host. A node no
	// committed membership names needs it; an identity that contradicts a
	// committed one is refused.
	AddMember(ctx context.Context, shardID, replicaID uint64, raftAddr, identity string) error

	// RemoveMember removes a replica from the specified shard.
	RemoveMember(ctx context.Context, shardID, replicaID uint64) error

	// PromoteMember promotes a committed observer of shardID to a voter,
	// keeping the address and identity the shard already committed for it;
	// nothing restarts. See pkg/service.AdminServicer.PromoteMember.
	PromoteMember(ctx context.Context, shardID, replicaID uint64) error

	// RequestSnapshot triggers an asynchronous snapshot for the
	// specified shard.
	RequestSnapshot(ctx context.Context, shardID uint64) error

	// Drain transitions the host into drain mode where new proposals
	// are rejected while in-flight operations complete.
	Drain(ctx context.Context) error

	// Capabilities returns the compile-time feature set of the QRDB binary.
	Capabilities(ctx context.Context) (*CapabilitiesResponse, error)

	// StartShard initializes and starts a Raft group for the given shard.
	// Members maps replicaID to address for initial cluster members.
	// Set Join to true when this node is joining an existing cluster.
	StartShard(ctx context.Context, req *StartShardRequest) error

	// StopShard stops the Raft group for the given shard.
	StopShard(ctx context.Context, shardID uint64) error

	// GetShardState returns the Raft state for a shard including
	// the configuration change index, term, and current leader.
	GetShardState(ctx context.Context, shardID uint64) (*ShardStateResponse, error)

	// GetTopology returns the full cluster topology as seen from
	// this node, including all loaded shards and their membership.
	GetTopology(ctx context.Context) (*TopologyResponse, error)

	// ReplicaStates returns, for each replica this node holds, its applied
	// index and state-machine hash: of shardID, or of every shard when
	// shardID is 0. The node answers for itself and never forwards, so
	// comparing replicas means asking every node. Requires
	// admin:replica_state.
	ReplicaStates(ctx context.Context, shardID uint64) (*ReplicaStatesResponse, error)

	// NodeCompaction returns the platform's node-keyspace compaction
	// policy -- the scheduled compaction of the keys outside every database
	// namespace -- or nil when none is set. It requires
	// admin:node_compaction, which only the system tenant can hold.
	NodeCompaction(ctx context.Context) (*DatabaseCompactionConfig, error)

	// SetNodeCompaction sets the platform's node-keyspace compaction
	// policy; nil turns it off. It returns the policy now in force, nil when
	// off. It requires admin:node_compaction (system tenant only).
	SetNodeCompaction(ctx context.Context, policy *DatabaseCompactionConfig) (*DatabaseCompactionConfig, error)

	// RetireJoinIdentity permanently refuses any future admission for a
	// node identity -- a fresh join-token mint, or a renewal of one whose
	// admission has lapsed -- after an admin decides it must never
	// (re-)join: a member removed from the cluster, or an identity whose
	// issued certificate must be treated as revoked. reason is an
	// optional, free-text operator note carried for audit only. See
	// pkg/service.JoinIdentityRetirer. Unlike MintJoinToken, its response
	// carries no secret, so it is a method on AdminClient directly rather
	// than a distinct capability interface callers type-assert for.
	RetireJoinIdentity(ctx context.Context, nodeID, reason string) error
}

// ClusterJoinTokenMinter mints a single-use, identity-bound member-side CSR
// join token, for an admin to hand to a joining node (see
// pkg/clusterenroll.MintJoinToken). It is a distinct interface from
// AdminClient, not a method on it, mirroring service.ClusterJoinTokenMinter
// on the server side: minting a token is an admission decision available
// only on a transport that has wired it, not a capability every AdminClient
// implementation must carry. A caller type-asserts for it
// (client.Admin().(transport.ClusterJoinTokenMinter)) rather than every
// transport needing a method it has no server-side route to call; see each
// transport package's own doc comment for which have.
//
// permission.ClusterJoinToken (ScopeCross, platform-only) gates the
// server-side route on every transport that implements this.
type ClusterJoinTokenMinter interface {
	MintJoinToken(ctx context.Context, req *MintJoinTokenRequest) (*MintJoinTokenResponse, error)
}

// SystemNodeSetter records whether an admitted node is one of the system
// tenant's own. It is a distinct interface from AdminClient for the identical
// reason ClusterJoinTokenMinter is: a caller type-asserts for it
// (client.Admin().(transport.SystemNodeSetter)).
//
// permission.AdminSystemNode (ScopeCross, platform-only) gates it on every
// transport.
type SystemNodeSetter interface {
	// SetSystemNode records it of the node admitted as replicaID of the system
	// shard. It fails when no standing admission has that number.
	SetSystemNode(ctx context.Context, replicaID uint64, systemNode bool) error
}

// ObserverMemberAdder adds a replica to a shard as a non-voting observer
// rather than a voter, for an admin to promote to a voter later with
// AdminClient.PromoteMember. It is a distinct interface from AdminClient,
// not a method on it, for the identical reason ClusterJoinTokenMinter is: a
// caller type-asserts for it (client.Admin().(transport.ObserverMemberAdder))
// rather than every transport needing a method it has no server-side route
// to call.
//
// permission.AdminAddMember (ScopeCross) gates the server-side route on
// every transport that implements this -- the same reconfiguration
// permission AddMember, RemoveMember and PromoteMember already require.
type ObserverMemberAdder interface {
	// AddObserverMember adds a new replica to the specified shard as an
	// observer. identity follows AdminClient.AddMember's own rule.
	AddObserverMember(ctx context.Context, shardID, replicaID uint64, raftAddr, identity string) error
}

// LeaderTransferrer hands a shard's leadership to a named replica. It is a
// distinct interface from AdminClient, as ObserverMemberAdder is: a caller
// type-asserts for it (client.Admin().(transport.LeaderTransferrer)). Every
// transport implements it. Over the wire the typed errors below arrive as a
// *RequestError whose Reason names them (LEADER_TRANSFER_TIMEOUT for the
// timeout); qrdb.ClusterClient.TransferLeadership rebuilds the typed value.
//
// permission.AdminRemoveMember (ScopeCross) gates it -- the permission
// RemoveMember already requires for the leadership move it makes before
// removing a leader.
type LeaderTransferrer interface {
	// TransferLeadership asks the node, which must lead shardID, to hand
	// leadership to targetReplicaID, a current voter, and returns once that
	// replica leads. It fails with *service.LeaderTransferTimeoutError when
	// the target has not taken over within the bound (a stopped target
	// never does), *service.UnknownShardError or *service.UnknownReplicaError
	// for an unknown shard or replica, *service.LeaderTransferTargetError
	// for an observer, witness or removed target, and *NotLeaderError, as
	// the other membership operations do, when the node does not lead.
	TransferLeadership(ctx context.Context, shardID, targetReplicaID uint64) error
}

// ReplicaStateHasher reports the applied index and SHA-256 state digest of
// every replica the answering node runs, isolated tenants' included, so a
// caller can compare replicas by asking every node: two replicas of a shard
// at the same applied index must report the same hash. It is a distinct
// interface from AdminClient, not a method on it, for the identical reason
// ClusterJoinTokenMinter is: a caller type-asserts for it
// (client.Admin().(transport.ReplicaStateHasher)). Every transport in this
// module implements it.
//
// permission.AdminStateHash (ScopeCross, system tenant only) gates the
// server-side route on every transport.
type ReplicaStateHasher interface {
	// StateHashes returns the state digest of every local replica whose
	// shard is in shardIDs; an empty shardIDs selects every shard. A shard
	// ID the node does not replicate selects nothing. One replica's failure
	// is reported in its own entry and never fails the call.
	StateHashes(ctx context.Context, shardIDs []uint64) (*StateHashesResponse, error)
}

// FeatureWithdrawer withdraws a cluster feature's activation that has not
// committed, on behalf of the connected node's system-shard replica, so the
// cluster can roll back to a release without the feature. It is a distinct
// interface from AdminClient, not a method on it, for the reason
// ReplicaStateHasher is: a caller type-asserts for it
// (client.Admin().(transport.FeatureWithdrawer)). Every transport in this
// module implements it.
//
// permission.AdminFeatureWithdraw (ScopeCross, system tenant only) gates the
// server-side route on every transport.
type FeatureWithdrawer interface {
	// WithdrawFeature withdraws feature and returns its decision record. A
	// feature whose activation committed is refused with a structured
	// refusal of reason featuregate.ReasonWithdrawActivated, and one the
	// node does not gate with featuregate.ReasonUnknownFeature; the SDK's
	// ClusterClient.WithdrawFeature rebuilds both typed.
	WithdrawFeature(ctx context.Context, feature string) (*FeatureWithdrawal, error)
}

// MetricsReader reads the connected node's Prometheus metrics as the text
// exposition format the node serves on its /metrics endpoint. It is an
// optional capability: a caller type-asserts for it
// (client.Admin().(transport.MetricsReader)). The REST transport implements
// it; a transport without it has no metrics read.
//
// The node serves the read to any authenticated caller; no permission
// gates it.
type MetricsReader interface {
	// MetricsText returns the node's metric families in the Prometheus
	// text exposition format, unparsed.
	MetricsText(ctx context.Context) (string, error)
}

// JoinRequestReviewer lists, approves and rejects CSRs a joiner queued
// through the tokenless member-side CSR approval path (see
// pkg/clusterenroll's approval queue). It is a distinct interface from
// AdminClient, not methods on it, for the identical reason
// ClusterJoinTokenMinter is: a caller type-asserts for it
// (client.Admin().(transport.JoinRequestReviewer)).
//
// permission.ClusterJoinToken (ScopeCross, platform-only) gates every
// method here on every transport that implements this -- the same
// whole-cluster admission decision minting a join token already requires.
type JoinRequestReviewer interface {
	// ListPendingJoinRequests returns every request awaiting a decision.
	ListPendingJoinRequests(ctx context.Context) ([]*PendingJoinRequest, error)

	// ApproveJoinRequest binds id's queued CSR to an operator-chosen node
	// identity (spiffe://<trust domain>/node/<nodeID>). The leaf is signed
	// the next time the joiner's own retry reaches the join listener, not
	// by this call. systemNode records the node as one of the system tenant's
	// own; it needs permission.AdminSystemNode as well.
	ApproveJoinRequest(ctx context.Context, id, nodeID string, systemNode bool) error

	// RejectJoinRequest records a terminal refusal of id's queued CSR.
	RejectJoinRequest(ctx context.Context, id, reason string) error
}

// ---------------------------------------------------------------------------
// MVCC operations
// ---------------------------------------------------------------------------

// MVCCClient provides MVCC-aware key-value operations with revision
// tracking, lease attachment, and range queries.
type MVCCClient interface {
	// PutWithLease stores a key-value pair with an attached lease.
	// When the lease expires, the key is automatically deleted.
	// Optional WriteOption controls the durability guarantee.
	PutWithLease(ctx context.Context, key string, value []byte, leaseID int64, opts ...WriteOption) (*MVCCKeyValue, error)

	// GetRevision retrieves a key-value pair with full MVCC revision
	// metadata. Optional ReadOption controls the consistency level.
	// Returns KeyNotFoundError when the key does not exist.
	GetRevision(ctx context.Context, key string, opts ...ReadOption) (*MVCCKeyValue, error)

	// GetAtRevision retrieves a key-value pair at a historical revision.
	// Optional ReadOption controls the consistency level.
	// Returns RevisionCompactedError when the revision has been compacted.
	GetAtRevision(ctx context.Context, key string, revision int64, opts ...ReadOption) (*MVCCKeyValue, error)

	// Range returns key-value pairs in the half-open interval [start, end).
	// Optional ReadOption controls the consistency level.
	Range(ctx context.Context, start, end []byte, rangeOpts RangeOptions, opts ...ReadOption) (*RangeResponse, error)

	// Compact discards all MVCC revisions older than the specified revision.
	Compact(ctx context.Context, revision int64) error

	// CurrentRevision returns the latest committed MVCC revision.
	CurrentRevision(ctx context.Context) (int64, error)

	// RestoreToRevision returns a bounded set of keys to the value they
	// held at an earlier MVCC revision by proposing new writes -- a
	// logical undo, never a Raft rewind. Exactly one of req.Prefix and
	// req.Keys must be set.
	RestoreToRevision(ctx context.Context, req *RestoreRevisionRequest) (*RestoreRevisionResult, error)

	// MovePrefix moves every live key under req.Src to req.Dst in one
	// revision with req.Ops, once req.Compares hold and the live count
	// under Src equals req.ExpectedKeys, and returns that revision. A
	// count mismatch or failed compare is a CommandConflictError; a
	// server whose scope cannot move a prefix answers Unimplemented.
	MovePrefix(ctx context.Context, req *MovePrefixRequest) (int64, error)
}

// ---------------------------------------------------------------------------
// Transaction operations
// ---------------------------------------------------------------------------

// TransactionClient provides atomic compare-and-swap transaction execution.
type TransactionClient interface {
	// ExecuteTransaction atomically evaluates compares and executes
	// the corresponding operation set. When all compares succeed,
	// success ops are applied; otherwise failure ops are applied.
	// Optional WriteOption controls the durability guarantee.
	ExecuteTransaction(ctx context.Context, req *TransactionRequest, opts ...WriteOption) (*TransactionResponse, error)
}

// TransactionServiceReporter is implemented by a TransactionClient that may
// be built without its server-side transaction service: it reports whether
// ExecuteTransaction can apply a transaction at all. Having the
// ExecuteTransaction method is not the capability; a client that implements
// this interface and reports false refuses every transaction.
type TransactionServiceReporter interface {
	HasTransactionService() bool
}

// ---------------------------------------------------------------------------
// Batch operations
// ---------------------------------------------------------------------------

// BatchClient provides atomic batch operation execution.
type BatchClient interface {
	// ExecuteBatch applies the given operations atomically. All
	// operations succeed or fail together. Optional WriteOption
	// controls the durability guarantee.
	ExecuteBatch(ctx context.Context, ops []Op, opts ...WriteOption) (*BatchResponse, error)

	// ImportFile parses and imports key-value pairs from the given
	// reader. The filename parameter is used for format auto-detection
	// when opts.Format is "auto" or empty. Returns statistics about
	// the import operation.
	//
	// Internally this drives ImportBegin/ImportAppend/ImportCommit below,
	// splitting data into chunks no larger than the transport's pre-auth
	// message cap -- there is no single-message import RPC on any
	// transport, and there is no larger-message opt-in. A caller that
	// wants finer control (streaming from a live source, managing its
	// own retry of a dropped chunk) drives the four session methods
	// directly instead of calling ImportFile.
	ImportFile(ctx context.Context, filename string, data io.Reader, opts ImportOptions) (*ImportResult, error)

	// ImportBegin starts a chunked import session and returns its ID.
	// See docs/transactions/architecture.md ("Import session").
	ImportBegin(ctx context.Context, opts ImportOptions) (string, error)

	// ImportAppend stages chunk as sequence seq of sessionID. seq must
	// be exactly one more than the last appended sequence, or equal to
	// it with identical bytes (an idempotent replay of a call whose
	// response the caller may not have seen).
	ImportAppend(ctx context.Context, sessionID string, seq uint64, chunk []byte) error

	// ImportCommit applies every staged chunk of sessionID atomically
	// and releases the session on success.
	ImportCommit(ctx context.Context, sessionID string) (*ImportResult, error)

	// ImportAbort releases sessionID without applying anything.
	ImportAbort(ctx context.Context, sessionID string) error
}

// DefaultImportChunkBytes is the chunk size ImportFile splits its input
// into on a transport that carries the chunk as raw bytes (a protobuf
// `bytes` field on gRPC/Unix, a wire frame on QUIC, a multipart field on
// REST). It is comfortably under config.DefaultTransportMaxMessageBytes
// (4 MiB, the universal pre-auth cap every transport applies by default),
// leaving headroom for that framing itself, so a chunk at this size is
// never itself refused as oversized.
//
// A transport that must re-encode the chunk before it is wire-sized --
// MCP, whose JSON-RPC body carries it as base64 text -- does NOT use this
// constant: base64 alone expands n bytes to 4n/3, so this chunk size would
// already consume the entire cap with no room left for the request's own
// envelope. See DefaultMCPImportChunkBytes.
const DefaultImportChunkBytes = 3 << 20

// mcpImportEnvelopeMargin is the space DefaultMCPImportChunkBytes reserves,
// out of config.DefaultTransportMaxMessageBytes, for everything in an
// ImportAppend call that is not the base64-encoded chunk itself: the
// surrounding JSON-RPC 2.0 request (method, id, params), the tool name,
// and the session_id and seq arguments. 64 KiB is generous for all of
// that combined -- a session ID is a short opaque token and seq is a
// single integer -- so the margin is headroom, not a tight fit.
const mcpImportEnvelopeMargin = 64 << 10

// ImportChunkBytesForEncodedMessage returns the largest raw chunk size
// whose base64 encoding, plus margin bytes reserved for everything else in
// the request, fits within maxMessageBytes. It floors to a multiple of 3
// so the encoding needs no padding, making the arithmetic exact rather
// than a worst-case estimate: base64 encodes exactly 4n/3 bytes for n a
// multiple of 3. A maxMessageBytes no larger than margin yields 0.
func ImportChunkBytesForEncodedMessage(maxMessageBytes, margin int) int {
	usable := maxMessageBytes - margin
	if usable <= 0 {
		return 0
	}
	return (usable / 4) * 3
}

// DefaultMCPImportChunkBytes is the chunk size ImportFile splits its input
// into on the MCP transport, whose JSON-RPC body has no binary framing and
// so carries each chunk as base64 text (see mcp.Transport.ImportAppend):
// derived from config.DefaultTransportMaxMessageBytes so that the encoded
// chunk, plus mcpImportEnvelopeMargin for the rest of the call, never
// itself exceeds the universal pre-auth body cap every transport applies
// by default (go-qrdb#576: the previous, transport-agnostic
// DefaultImportChunkBytes encoded to exactly the cap's size, leaving zero
// room for the envelope around it).
var DefaultMCPImportChunkBytes = ImportChunkBytesForEncodedMessage(config.DefaultTransportMaxMessageBytes, mcpImportEnvelopeMargin)

// ImportFileChunked is the shared implementation of BatchClient.ImportFile:
// it drives client's own ImportBegin/ImportAppend/ImportCommit/ImportAbort
// to carry data as a chunked session, so every transport's ImportFile is a
// one-line call to this function rather than five separate copies of the
// same chunking loop. chunkSize <= 0 resolves to DefaultImportChunkBytes.
//
// A failure after ImportBegin -- reading data, appending a chunk or
// committing -- aborts the session (best-effort, see abortImport) rather than
// leaving it to expire on its lease TTL: the session ID is not returned, so
// the caller cannot retry it. A caller that wants to retry a failed commit
// without uploading again drives the session methods itself.
func ImportFileChunked(ctx context.Context, client BatchClient, filename string, data io.Reader, opts ImportOptions, chunkSize int) (*ImportResult, error) {
	if chunkSize <= 0 {
		chunkSize = DefaultImportChunkBytes
	}
	opts.Filename = filename

	sessionID, err := client.ImportBegin(ctx, opts)
	if err != nil {
		return nil, err
	}

	buf := make([]byte, chunkSize)
	var seq uint64
	for {
		n, readErr := io.ReadFull(data, buf)
		if n > 0 {
			if appendErr := client.ImportAppend(ctx, sessionID, seq, buf[:n]); appendErr != nil {
				abortImport(ctx, client, sessionID)
				return nil, appendErr
			}
			seq++
		}
		if readErr == io.EOF || readErr == io.ErrUnexpectedEOF {
			break
		}
		if readErr != nil {
			abortImport(ctx, client, sessionID)
			return nil, &RequestError{Method: "ImportFile", Err: readErr}
		}
	}

	// The server keeps a session whose commit failed so the commit can be
	// retried, but the session ID never leaves this function.
	res, err := client.ImportCommit(ctx, sessionID)
	if err != nil {
		abortImport(ctx, client, sessionID)
		return nil, err
	}
	return res, nil
}

// importAbortTimeout bounds the abort ImportFileChunked issues for a failed
// import, so a stalled server cannot hold the failed call open.
const importAbortTimeout = 5 * time.Second

// abortImport releases sessionID after a failed import. It runs detached from
// ctx, since the import may have failed because ctx ended. The abort's error
// is dropped: the caller gets the error that failed the import, and a session
// that could not be released expires on its lease TTL.
func abortImport(ctx context.Context, client BatchClient, sessionID string) {
	abortCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), importAbortTimeout)
	defer cancel()
	_ = client.ImportAbort(abortCtx, sessionID)
}

// ---------------------------------------------------------------------------
// Watch operations
// ---------------------------------------------------------------------------

// WatchClient provides event streaming for key changes.
type WatchClient interface {
	// Watch creates a watcher that delivers events for the specified
	// key. Returns a channel of WatchResponse that is closed when the
	// watch ends. The caller must cancel the context to stop watching.
	Watch(ctx context.Context, key string, opts WatchOptions) (<-chan WatchResponse, error)

	// WatchPrefix creates a watcher that delivers events for all keys
	// matching the given prefix.
	WatchPrefix(ctx context.Context, prefix string, opts WatchOptions) (<-chan WatchResponse, error)
}

// ---------------------------------------------------------------------------
// Lease operations
// ---------------------------------------------------------------------------

// LeaseClient provides distributed lease management.
type LeaseClient interface {
	// LeaseGrant creates a new lease with the specified TTL in seconds.
	LeaseGrant(ctx context.Context, ttl int64) (*LeaseInfo, error)

	// LeaseRevoke immediately expires a lease and deletes attached keys.
	LeaseRevoke(ctx context.Context, leaseID int64) error

	// LeaseKeepAlive resets the TTL on an existing lease.
	LeaseKeepAlive(ctx context.Context, leaseID int64) (*LeaseInfo, error)

	// LeaseTimeToLive returns the current state of a lease.
	LeaseTimeToLive(ctx context.Context, leaseID int64) (*LeaseInfo, error)

	// LeaseList returns all active leases.
	LeaseList(ctx context.Context) ([]*LeaseInfo, error)
}

// ---------------------------------------------------------------------------
// Distributed lock operations
// ---------------------------------------------------------------------------

// LockClient provides distributed lock management with fencing tokens.
type LockClient interface {
	// LockAcquire acquires a distributed lock, blocking until the lock is
	// available or the context is cancelled.
	LockAcquire(ctx context.Context, req *LockAcquireRequest) (*LockInfo, error)

	// LockTryLock attempts to acquire the lock without blocking.
	// Returns an error immediately when the lock is held by another owner.
	LockTryLock(ctx context.Context, req *LockAcquireRequest) (*LockInfo, error)

	// LockRelease releases the lock identified by key and fencing token.
	// Returns an error when the fencing token does not match the current lock.
	LockRelease(ctx context.Context, req *LockReleaseRequest) error

	// LockExtend refreshes the TTL of an existing lock via lease keepalive.
	// Returns an error when the fencing token does not match the current lock.
	LockExtend(ctx context.Context, req *LockExtendRequest) (*LockInfo, error)

	// LockStatus returns the current lock state for key, or nil when not locked.
	LockStatus(ctx context.Context, key string) (*LockInfo, error)

	// LockList returns all active locks whose keys start with the given prefix.
	// An empty prefix returns all active locks.
	LockList(ctx context.Context, prefix string) (*LockListResponse, error)
}

// ---------------------------------------------------------------------------
// Index operations
// ---------------------------------------------------------------------------

// IndexClient provides secondary index management operations.
type IndexClient interface {
	// IndexCreate creates a new secondary index with the given name,
	// field, and configuration.
	IndexCreate(ctx context.Context, name, fieldName string, config IndexConfig) error

	// IndexDrop removes a secondary index by name.
	IndexDrop(ctx context.Context, name string) error

	// IndexQuery returns entity keys matching an exact value in an index.
	IndexQuery(ctx context.Context, indexName, value string) (*IndexQueryResponse, error)

	// IndexScan returns entries in an index within a value range [start, end).
	// A nil start or end is an OPEN bound on that side, distinct from a non-nil
	// empty bound which is an explicit "" value (go-qrdb#36). A one-sided range
	// such as Team >= "beta" passes a non-nil start and a nil end.
	IndexScan(ctx context.Context, indexName string, start, end *string) (*IndexScanResponse, error)

	// IndexList returns the names of all registered indexes.
	IndexList(ctx context.Context) (*IndexListResponse, error)
}

// ---------------------------------------------------------------------------
// Time-series operations
// ---------------------------------------------------------------------------

// TimeSeriesClient provides time-series data ingestion and querying.
type TimeSeriesClient interface {
	// TSWrite stores a single time-series data point.
	TSWrite(ctx context.Context, point *TSDataPoint) error

	// TSWriteBatch stores multiple time-series data points atomically.
	TSWriteBatch(ctx context.Context, points []TSDataPoint) error

	// TSQuery retrieves data points for a metric within a time range.
	TSQuery(ctx context.Context, req *TSQueryRequest) (*TSQueryResponse, error)

	// TSAggregate computes an aggregation over data points in a time range.
	TSAggregate(ctx context.Context, req *TSAggregateRequest) (*TSAggregateResponse, error)

	// TSWritePoint stores a single validated data point.
	TSWritePoint(ctx context.Context, point *TSDataPoint) error

	// TSRichQuery performs a rich query with aggregation, downsampling, and grouping.
	TSRichQuery(ctx context.Context, req *TSRichQueryRequest) (*TSRichQueryResponse, error)

	// TSDeleteSeries deletes time-series data matching the criteria.
	TSDeleteSeries(ctx context.Context, req *TSDeleteRequest) (*TSDeleteResponse, error)

	// TSGetRetention retrieves the retention policy for a metric.
	TSGetRetention(ctx context.Context, req *TSGetRetentionRequest) (*TSGetRetentionResponse, error)

	// TSSetRetention sets the retention policy for a metric.
	TSSetRetention(ctx context.Context, req *TSSetRetentionRequest) error

	// TSListMetrics lists metric names matching a prefix.
	TSListMetrics(ctx context.Context, req *TSListMetricsRequest) (*TSListMetricsResponse, error)
}

// ---------------------------------------------------------------------------
// Vector operations
// ---------------------------------------------------------------------------

// VectorClient provides vector database operations including namespace
// management, vector CRUD, similarity search, and index maintenance.
type VectorClient interface {
	// CreateNamespace creates a new vector namespace.
	CreateNamespace(ctx context.Context, req *CreateNamespaceRequest) (*CreateNamespaceResponse, error)

	// UpdateNamespace changes a namespace's index parameters and metadata in
	// place, keeping every vector, and reports whether the new index
	// parameters need a rebuild. A missing namespace is a
	// NamespaceNotFoundError and a dimension change a DimensionMismatchError.
	UpdateNamespace(ctx context.Context, req *UpdateNamespaceRequest) (*UpdateNamespaceResponse, error)

	// DeleteNamespace removes a namespace and all its vectors.
	DeleteNamespace(ctx context.Context, req *DeleteNamespaceRequest) (*DeleteNamespaceResponse, error)

	// ListNamespaces returns all vector namespaces.
	ListNamespaces(ctx context.Context, req *ListNamespacesRequest) (*ListNamespacesResponse, error)

	// GetNamespaceInfo returns metadata about a namespace.
	GetNamespaceInfo(ctx context.Context, req *GetNamespaceInfoRequest) (*GetNamespaceInfoResponse, error)

	// UpsertVector inserts or updates a vector in a namespace.
	UpsertVector(ctx context.Context, req *UpsertVectorRequest) (*UpsertVectorResponse, error)

	// GetVector retrieves a single vector by ID.
	GetVector(ctx context.Context, req *GetVectorRequest) (*GetVectorResponse, error)

	// DeleteVector removes a single vector by ID.
	DeleteVector(ctx context.Context, req *DeleteVectorRequest) (*DeleteVectorResponse, error)

	// BatchUpsert inserts or updates multiple vectors.
	BatchUpsert(ctx context.Context, req *BatchUpsertRequest) (*BatchUpsertResponse, error)

	// BatchDeleteVectors removes multiple vectors by ID.
	BatchDeleteVectors(ctx context.Context, req *BatchDeleteVectorsRequest) (*BatchDeleteVectorsResponse, error)

	// ListVectors returns a paginated list of vectors.
	ListVectors(ctx context.Context, req *ListVectorsRequest) (*ListVectorsResponse, error)

	// UpdateMetadata updates the metadata for an existing vector.
	UpdateMetadata(ctx context.Context, req *UpdateVectorMetadataRequest) (*UpdateVectorMetadataResponse, error)

	// SearchSimilar performs a k-nearest-neighbor search.
	SearchSimilar(ctx context.Context, req *SearchSimilarRequest) (*SearchSimilarResponse, error)

	// SearchByMetadata returns vectors matching metadata filters.
	SearchByMetadata(ctx context.Context, req *SearchByMetadataRequest) (*SearchByMetadataResponse, error)

	// HybridSearch combines vector similarity and metadata filtering.
	HybridSearch(ctx context.Context, req *HybridSearchRequest) (*HybridSearchResponse, error)

	// SearchByID searches using an existing vector's ID as the query.
	SearchByID(ctx context.Context, req *SearchByIDRequest) (*SearchByIDResponse, error)

	// RebuildIndex triggers an asynchronous index rebuild.
	RebuildIndex(ctx context.Context, req *RebuildIndexRequest) (*RebuildIndexResponse, error)

	// GetRebuildProgress returns the current progress of an index rebuild.
	GetRebuildProgress(ctx context.Context, req *GetRebuildProgressRequest) (*GetRebuildProgressResponse, error)

	// GetIndexStats returns statistics about a namespace's vector index.
	GetIndexStats(ctx context.Context, req *GetIndexStatsRequest) (*GetIndexStatsResponse, error)

	// CompactNamespace triggers compaction of a namespace's storage.
	CompactNamespace(ctx context.Context, req *CompactNamespaceRequest) (*CompactNamespaceResponse, error)

	// GetCompactionProgress returns the current progress of a compaction.
	GetCompactionProgress(ctx context.Context, req *GetCompactionProgressRequest) (*GetCompactionProgressResponse, error)
}

// ---------------------------------------------------------------------------
// User management operations
// ---------------------------------------------------------------------------

// UserClient provides user management operations.
type UserClient interface {
	// CreateUser creates a new passwordless user. The username must be
	// unique within the tenant.
	CreateUser(ctx context.Context, req *CreateUserRequest) (*User, error)

	// GetUser retrieves a user by its globally unique ID.
	GetUser(ctx context.Context, id uint64) (*User, error)

	// GetUserByUsername retrieves a user by tenant-scoped username. The
	// tenantID may be empty to use the default tenant. Returns ErrNotFound
	// when no user with the given username exists in the tenant.
	GetUserByUsername(ctx context.Context, tenantID, username string) (*User, error)

	// GetUserByEmail retrieves a user by tenant-scoped email — the canonical
	// login key. The tenantID may be empty to use the default tenant. Returns
	// ErrNotFound when no user with the given email exists in the tenant.
	//
	// The tenant is part of the key, not a filter: an email is unique within a
	// tenant, not globally, so the same address may name different people in
	// two tenants.
	GetUserByEmail(ctx context.Context, tenantID, email string) (*User, error)

	// GetUserByCertThumbprint resolves a user by an mTLS certificate's SPKI
	// thumbprint via the server-side secondary index. This is the mTLS-auth
	// hot path: callers compute ComputeSPKIThumbprint(peerCert) and resolve
	// the bound user synchronously. Returns ErrNotFound when no user is
	// bound to the thumbprint.
	GetUserByCertThumbprint(ctx context.Context, thumbprint string) (*User, error)

	// AddCertBinding binds an mTLS certificate's SPKI thumbprint to the user
	// server-side so GetUserByCertThumbprint resolves it. A notAfterUnix > 0
	// sets the binding's expiry; otherwise the binding never expires. This is
	// the enrollment seam used to bind an admin's certificate to a user.
	AddCertBinding(ctx context.Context, userID uint64, thumbprint string, notAfterUnix int64) (*User, error)

	// ActivateWithCertBinding binds an mTLS certificate's SPKI thumbprint to
	// a PENDING account that holds no binding and moves the account to
	// active, in one conditional commit: the account gets its first
	// credential and becomes usable at once, or nothing is written. A
	// notAfterUnix > 0 sets the binding's expiry; otherwise the binding never
	// expires.
	//
	// Any other account -- active, disabled or suspended, or pending with a
	// binding already -- is refused with *AccountNotPendingError (match it
	// with errors.As) and nothing is written, so of concurrent activations of
	// one account exactly one succeeds. A thumbprint bound to another account
	// is refused as AddCertBinding refuses it.
	//
	// It binds a key, so it is authorized exactly as AddCertBinding: the
	// users:add_cert_binding permission and the certificate target rule.
	ActivateWithCertBinding(ctx context.Context, userID uint64, thumbprint string, notAfterUnix int64) (*User, error)

	// RemoveCertBinding withdraws an mTLS certificate's SPKI thumbprint from
	// the user server-side, so GetUserByCertThumbprint no longer resolves it
	// and a certificate issued for that key no longer authenticates as the
	// account. It is the counterpart of AddCertBinding and the only way to
	// unenroll a key.
	//
	// It is NOT certificate revocation. Revocation refuses a certificate;
	// a binding is over the SubjectPublicKeyInfo and outlives every
	// certificate issued for that key, so a re-issue for the same key
	// authenticates again until the binding is withdrawn.
	//
	// Withdrawing the LAST binding WIDENS the account: an empty binding set
	// states no restriction, so it returns to admitting any certificate whose
	// CN and OU name it. Enrol the replacement first.
	RemoveCertBinding(ctx context.Context, userID uint64, thumbprint string) (*User, error)

	// UpdateUser applies partial updates to an existing user.
	UpdateUser(ctx context.Context, req *UpdateUserRequest) (*User, error)

	// DeleteUser removes a non-system user by ID.
	DeleteUser(ctx context.Context, id uint64) error

	// ListUsers returns a paginated list of users for the given tenant.
	ListUsers(ctx context.Context, req *ListUsersRequest) (*ListUsersResponse, error)

	// EnableUser activates a user account.
	EnableUser(ctx context.Context, id uint64) error

	// ActivatePending moves a PENDING account to active in one conditional
	// commit, for flows that establish the account's credential first. Any
	// other lifecycle -- active, disabled or deleting, including one
	// committed between the call's read and its write -- is refused with
	// *AccountNotPendingError (match it with errors.As) and nothing is
	// written, so of concurrent activations of one account exactly one
	// succeeds. It is the lifecycle transition to active, so it is authorized
	// exactly as EnableUser: the users:enable permission.
	ActivatePending(ctx context.Context, userID uint64) (*User, error)

	// DisableUser deactivates a user account.
	DisableUser(ctx context.Context, id uint64) error

	// SuspendUser moves an active user account to suspended, refusing its
	// requests, including those carrying a token issued before the
	// suspension, until it is unsuspended. Suspending a suspended user
	// succeeds; any other source state is refused with the typed lifecycle
	// error.
	SuspendUser(ctx context.Context, id uint64) error

	// UnsuspendUser moves a suspended user account back to active.
	// Unsuspending an active user succeeds; any other source state is
	// refused with the typed lifecycle error.
	UnsuspendUser(ctx context.Context, id uint64) error
}

// ---------------------------------------------------------------------------
// Role management operations
// ---------------------------------------------------------------------------

// RoleClient provides role management operations.
type RoleClient interface {
	// CreateRole creates a new role with a generated UUID. The name must
	// be unique within the tenant.
	CreateRole(ctx context.Context, req *CreateRoleRequest) (*Role, error)

	// GetRole retrieves a role by its globally unique ID.
	GetRole(ctx context.Context, id string) (*Role, error)

	// GetRoleByName retrieves a role by its tenant-scoped name.
	GetRoleByName(ctx context.Context, req *GetRoleByNameRequest) (*Role, error)

	// UpdateRole applies partial updates to an existing role.
	UpdateRole(ctx context.Context, req *UpdateRoleRequest) (*Role, error)

	// DeleteRole removes a non-system role by ID.
	DeleteRole(ctx context.Context, id string) error

	// ListRoles returns a paginated list of roles for the given tenant.
	ListRoles(ctx context.Context, req *ListRolesRequest) (*ListRolesResponse, error)

	// AssignRole assigns a role to a user.
	AssignRole(ctx context.Context, userID uint64, roleID string) error

	// UnassignRole removes a role assignment from a user.
	UnassignRole(ctx context.Context, userID uint64, roleID string) error

	// ListPermissions returns all available permission categories for
	// UI rendering.
	ListPermissions(ctx context.Context) (*ListPermissionsResponse, error)

	// ResolvePermissions returns the union of effective permissions for the
	// given role IDs (sorted, deduplicated).
	ResolvePermissions(ctx context.Context, req *ResolvePermissionsRequest) (*ResolvePermissionsResponse, error)

	// ReconcileBuiltInRoles converges the tenant's stored built-in roles onto
	// the server build's definitions: permissions the build now grants are
	// added, permissions it no longer grants are removed, and custom roles are
	// left untouched. It is the ONLY way to rewrite a built-in role's grants —
	// UpdateRole refuses a system role by design — and it is idempotent: a
	// converged tenant reports no changed roles and nothing is written.
	//
	// A consumer that contributes its own permissions to the server's registry
	// calls this AFTER those permissions are registered, or it will converge
	// every tenant onto a definition missing its own verbs.
	ReconcileBuiltInRoles(ctx context.Context, req *ReconcileRolesRequest) (*ReconcileRolesResponse, error)

	// ReconcileBuiltInRolesAllTenants runs ReconcileBuiltInRoles for EVERY
	// tenant the serving node knows, in one pass: the way an embedding node's
	// service principal brings every tenant's built-ins up to date after an
	// upgrade renamed a permission. It needs the cross-scope
	// roles:reconcile_all, effective only for a system-tenant caller. A
	// tenant whose barrier is sealed, or that the node refuses, is reported
	// in Skipped; one tenant's failure is reported in Failed and never stops
	// the pass, so the caller decides on Failed.
	//
	// Run the system tenant's own ReconcileBuiltInRoles first when its
	// built-ins predate roles:reconcile_all: that grants it.
	ReconcileBuiltInRolesAllTenants(ctx context.Context) (*ReconcileAllTenantsRolesResponse, error)
}

// GroupClient provides IAM group management. A group is a named set of roles
// of one tenant; its members hold those roles. Membership is recorded on the
// user record, and a role reaching a user through a group passes the same
// escalation guard as AssignRole.
type GroupClient interface {
	// CreateGroup creates a group; the name must be unique within the tenant.
	CreateGroup(ctx context.Context, req *CreateGroupRequest) (*Group, error)

	// GetGroup retrieves a group by its ID.
	GetGroup(ctx context.Context, id string) (*Group, error)

	// GetGroupByName retrieves a group by its tenant-scoped name.
	GetGroupByName(ctx context.Context, req *GetGroupByNameRequest) (*Group, error)

	// UpdateGroup changes a group's name, description or role set.
	UpdateGroup(ctx context.Context, req *UpdateGroupRequest) (*Group, error)

	// DeleteGroup removes the group from every member, then the group.
	DeleteGroup(ctx context.Context, id string) error

	// ListGroups returns a page of the tenant's groups.
	ListGroups(ctx context.Context, req *ListGroupsRequest) (*ListGroupsResponse, error)

	// AddGroupMember adds a user to a group of the user's own tenant.
	AddGroupMember(ctx context.Context, userID uint64, groupID string) error

	// RemoveGroupMember removes a user from a group.
	RemoveGroupMember(ctx context.Context, userID uint64, groupID string) error

	// ListGroupMembers returns the members of a group ordered by user ID.
	ListGroupMembers(ctx context.Context, groupID string) (*ListGroupMembersResponse, error)
}

// ---------------------------------------------------------------------------
// Certificate management operations
// ---------------------------------------------------------------------------

// CertClient provides certificate management operations.
type CertClient interface {
	// IssueCert issues a certificate from a CSR for an existing account of
	// the caller's own tenant, signed by that tenant's own CA, and binds it
	// to the account. No private key leaves the caller.
	//
	// BREAKING: this replaces GenerateCert, which had the server generate
	// the client's private key and return it.
	IssueCert(ctx context.Context, req *IssueCertRequest) (*EnrolledCert, error)

	// EnrollCert binds a bring-your-own certificate to an existing account of
	// the caller's own tenant, after verifying it chains to one of the
	// tenant's trust anchors and authenticates as that account.
	EnrollCert(ctx context.Context, req *EnrollCertRequest) (*EnrolledCert, error)

	// IssueDelegation has the caller's own tenant's CA issue a short-lived
	// delegation certificate from a CSR: the named service principal may act
	// inside the tenant with at most the delegated scope, intersected with
	// its own grants. The system tenant and a delegated caller are refused.
	IssueDelegation(ctx context.Context, req *IssueDelegationRequest) (*IssuedDelegation, error)

	// PutDelegationPolicy writes the caller's own tenant's standing
	// delegation policy for a service principal, replacing any it holds.
	// It takes certs:delegate and is audited; a delegated caller is refused.
	PutDelegationPolicy(ctx context.Context, req *DelegationPolicyRequest) (*DelegationPolicy, error)

	// ListDelegationPolicies lists the caller's own tenant's standing
	// delegation policies.
	ListDelegationPolicies(ctx context.Context) ([]DelegationPolicy, error)

	// DeleteDelegationPolicy revokes the caller's own tenant's standing
	// delegation policy for principal: nothing is minted under it again.
	DeleteDelegationPolicy(ctx context.Context, principal string) error

	// RevokeCert marks a certificate serial as revoked and reports what the
	// target node found: RevokeResult.RecordFound distinguishes a
	// certificate the target holds a record for from a deny-by-serial
	// revocation of one it does not. Both are successes -- the marker is
	// written unconditionally -- which is why the distinction is carried in
	// the result rather than the error return.
	//
	// BREAKING (go-qrdb#287): this method previously returned only error.
	RevokeCert(ctx context.Context, serial string) (*RevokeResult, error)

	// ListCerts lists all issued client certificates for a tenant.
	ListCerts(ctx context.Context, tenantID string) (*ListCertsResponse, error)
}

// ---------------------------------------------------------------------------
// Invitation self-enrolment
// ---------------------------------------------------------------------------

// InvitationClient provides invitation-based self-enrolment: the way an
// ordinary user gets a first certificate for a key nobody else ever held.
//
// It is deliberately its own interface, not folded into UserClient or
// CertClient: RedeemInvitation is the one verb an UNCONNECTED, unauthenticated
// caller may invoke, and a transport that cannot yet carry it (no wire
// support implemented) simply does not implement InvitationClient, rather
// than every UserClient/CertClient implementation being forced to grow a
// method it cannot serve.
type InvitationClient interface {
	// InviteUser creates a pending account in the caller's own tenant -- or
	// re-invites one that is still pending -- and returns a single-use
	// enrolment token, returned exactly once. The invited user redeems it,
	// unauthenticated, with RedeemInvitation.
	InviteUser(ctx context.Context, req *InviteUserRequest) (*Invitation, error)

	// RedeemInvitation is UNAUTHENTICATED: the token from InviteUser is the
	// authority. The redeemer presents the tenant, the token and a CSR for
	// their own key (proof of possession) -- or a bring-your-own certificate
	// over that key -- and gets a certificate for the invited account, which
	// is activated with the binding in the same operation. No Connect is
	// required first: an unconnected client dials for this one call.
	RedeemInvitation(ctx context.Context, req *RedeemInvitationRequest) (*EnrolledCert, error)

	// Register is UNAUTHENTICATED: a caller with no account asks for one in
	// an open tenant, presenting a CSR for their own key (or a
	// bring-your-own certificate over it). The tenant's registration mode
	// decides; an invite_only, unknown or inactive tenant refuses with one
	// indistinguishable error. No Connect is required first.
	Register(ctx context.Context, req *RegisterRequest) (*RegisterResult, error)
}

// ---------------------------------------------------------------------------
// DEK operations
// ---------------------------------------------------------------------------

// DEKClient serves the caller's per-tenant data encryption keyring: a
// versioned set of AES-256-GCM keys that never leave the server.
//
// Every method acts on the caller's own tenant. A request naming another
// tenant is refused with PermissionDenied (403), from the system tenant too.
// Rotation keeps old versions decrypting; Rewrap moves a ciphertext to the
// current version; Retire destroys an old version and refuses the current
// one. The keyring cannot know where ciphertexts are stored, so rewrap
// everything under a version before retiring it.
//
// A tenant also keeps named keys beside that default keyring, each a separate
// key with its own versions. Status, rotate, encrypt and decrypt act on the
// named key their request's KeyName names, or on the default keyring when it
// is empty. A node whose DEK provider has no named keys answers a named-key
// call with Unimplemented (501).
type DEKClient interface {
	// TenantDEKStatus returns the keyring's versions. It never returns keys.
	TenantDEKStatus(ctx context.Context, req *TenantDEKRequest) (*TenantDEKStatusResponse, error)

	// TenantDEKRotate adds a key version and makes it current.
	TenantDEKRotate(ctx context.Context, req *TenantDEKRequest) (*TenantDEKStatusResponse, error)

	// TenantDEKRetire destroys an old key version's key.
	TenantDEKRetire(ctx context.Context, req *TenantDEKRetireRequest) (*TenantDEKStatusResponse, error)

	// TenantDEKEncrypt seals plaintext under the current key version.
	TenantDEKEncrypt(ctx context.Context, req *TenantDEKEncryptRequest) (*TenantDEKEncryptResponse, error)

	// TenantDEKDecrypt opens a ciphertext sealed for the caller's tenant.
	TenantDEKDecrypt(ctx context.Context, req *TenantDEKDecryptRequest) (*TenantDEKDecryptResponse, error)

	// TenantDEKRewrap re-seals a ciphertext under the current key version
	// without returning its plaintext.
	TenantDEKRewrap(ctx context.Context, req *TenantDEKRewrapRequest) (*TenantDEKRewrapResponse, error)

	// TenantDEKCreateKey creates a named key at version 1. A name that is
	// taken, by a destroyed key too, is refused with AlreadyExists (409).
	TenantDEKCreateKey(ctx context.Context, req *TenantDEKKeyRequest) (*TenantDEKKey, error)

	// TenantDEKListKeys lists the named keys, sorted by name. It never
	// returns keys' material, and does not list the default keyring. The
	// request's KeyName is not used.
	TenantDEKListKeys(ctx context.Context, req *TenantDEKRequest) (*TenantDEKListKeysResponse, error)

	// TenantDEKDisableKey disables a named key, one-way: encrypt, decrypt and
	// rotate under its name are refused with FailedPrecondition (409) from
	// then on.
	TenantDEKDisableKey(ctx context.Context, req *TenantDEKKeyRequest) (*TenantDEKStatusResponse, error)

	// TenantDEKDestroyKey destroys the key of every version of a named key,
	// enabled or disabled. Its ciphertexts can never be decrypted again and
	// its name stays taken.
	TenantDEKDestroyKey(ctx context.Context, req *TenantDEKKeyRequest) (*TenantDEKStatusResponse, error)
}

// ---------------------------------------------------------------------------
// Barrier operations
// ---------------------------------------------------------------------------

// BarrierClient manages the cryptographic barrier that protects data at rest.
type BarrierClient interface {
	// BarrierInitialize initializes the barrier with a single master key.
	BarrierInitialize(ctx context.Context, req *BarrierInitializeRequest) error

	// BarrierUnseal unseals the barrier using the master key.
	BarrierUnseal(ctx context.Context, req *BarrierUnsealRequest) error

	// BarrierChangePassphrase re-wraps the root key of the unsealed,
	// passphrase-sealed system barrier under req.Next once req.Current opens
	// it. A wrong current passphrase is refused as PermissionDenied and
	// changes nothing; a concurrent root-key write is refused as Aborted.
	BarrierChangePassphrase(ctx context.Context, req *BarrierChangePassphraseRequest) error

	// BarrierSeal seals the barrier, preventing further data access until
	// it is unsealed again.
	BarrierSeal(ctx context.Context) error

	// BarrierStatus returns the current state of the cryptographic barrier.
	BarrierStatus(ctx context.Context) (*BarrierStatusResponse, error)

	// BarrierClusterUnseal clears a cluster-wide seal of the node barrier and
	// returns its cluster seal state. It unseals nothing: the node it reaches
	// must already have unsealed itself.
	BarrierClusterUnseal(ctx context.Context) (*ClusterSeal, error)

	// BarrierInitializeShamir initializes the barrier under Shamir custody
	// and distributes one sealed share envelope to each holder enrolled in
	// the unseal domain. Share material is never returned; each holder
	// claims its own envelope via ShareClaimBegin/ShareClaimComplete.
	BarrierInitializeShamir(ctx context.Context, req *BarrierInitializeShamirRequest) (*BarrierInitializeShamirResponse, error)

	// BarrierEnableEncryption migrates a previously-unencrypted barrier to a
	// keyed strategy. The migration runs asynchronously on the server (a
	// system-scope migration recycles the data-plane server in process); the
	// response acknowledges the start and clients poll BarrierStatus for the
	// strategy change. Supported on every transport -- REST, gRPC, Unix,
	// QUIC, MCP and embedded -- and refuses with a typed error when the node
	// has no EncryptionMigrator configured.
	BarrierEnableEncryption(ctx context.Context, req *BarrierEnableEncryptionRequest) (*BarrierEnableEncryptionResponse, error)

	// BarrierGenerateRecoveryKeys generates the independent recovery key and
	// distributes it to the holders enrolled in the recovery domain.
	BarrierGenerateRecoveryKeys(ctx context.Context, req *BarrierGenerateRecoveryKeysRequest) (*BarrierRecoveryKeysResponse, error)

	// BarrierDeleteRecoveryKeys deletes all stored recovery keys.
	BarrierDeleteRecoveryKeys(ctx context.Context) error

	// BarrierHasRecoveryKeys checks whether recovery keys have been
	// generated.
	BarrierHasRecoveryKeys(ctx context.Context) (*BarrierHasRecoveryKeysResponse, error)

	// OfficerRegister enrols a share holder (Security Officer or key
	// custodian) in the unseal domain. The CA-issued certificate in the
	// response must reach the holder out of band.
	OfficerRegister(ctx context.Context, req *OfficerRegisterRequest) (*OfficerRegisterResponse, error)

	// OfficerList lists the unseal domain's holders and their claim state.
	OfficerList(ctx context.Context) ([]*OfficerStatus, error)

	// ShareClaimBegin issues a claim nonce to the named unseal-domain holder,
	// who must present its certificate on the connection.
	ShareClaimBegin(ctx context.Context, req *ShareClaimBeginRequest) (*ShareClaimBeginResponse, error)

	// ShareClaimComplete verifies the holder's nonce signature and delivers
	// its sealed share envelope exactly once.
	ShareClaimComplete(ctx context.Context, req *ShareClaimCompleteRequest) (*ShareClaimCompleteResponse, error)

	// RecoveryOfficerRegister enrols a recovery-domain holder.
	RecoveryOfficerRegister(ctx context.Context, req *OfficerRegisterRequest) (*OfficerRegisterResponse, error)

	// RecoveryShareClaimBegin issues a claim nonce to a recovery holder.
	RecoveryShareClaimBegin(ctx context.Context, req *ShareClaimBeginRequest) (*ShareClaimBeginResponse, error)

	// RecoveryShareClaimComplete delivers a recovery holder's envelope once.
	RecoveryShareClaimComplete(ctx context.Context, req *ShareClaimCompleteRequest) (*ShareClaimCompleteResponse, error)

	// BarrierQuorumBegin issues the factor challenge a holder answers to
	// submit a share. It is reachable while the barrier is sealed.
	BarrierQuorumBegin(ctx context.Context, req *QuorumBeginRequest) (*QuorumChallenge, error)

	// BarrierQuorumSubmit submits one authenticated holder's share toward
	// the open round for (domain, op): unseal and recover open the barrier,
	// seal seals it, root-token derives the root token, rekey completes an
	// open rekey. Each holder counts once per round.
	BarrierQuorumSubmit(ctx context.Context, req *QuorumSubmitRequest) (*QuorumOutcome, error)

	// BarrierRekeyStart opens a rekey round.
	BarrierRekeyStart(ctx context.Context, req *RekeyStartRequest) (*QuorumRound, error)

	// BarrierOfficerRevoke revokes a holder through a quorum-gated rekey
	// that drops it atomically.
	BarrierOfficerRevoke(ctx context.Context, req *OfficerRevokeRequest) (*QuorumRound, error)
}

// ---------------------------------------------------------------------------
// Ceremony operations
// ---------------------------------------------------------------------------

// CeremonyClient manages the initialization ceremony lifecycle including
// M-of-N officer enrollment, certificate claims, and share distribution.
type CeremonyClient interface {
	// CeremonyInitialize starts the initialization ceremony with the
	// provided configuration.
	CeremonyInitialize(ctx context.Context, req *CeremonyInitializeRequest) (*CeremonyInitializeResponse, error)

	// CeremonyStatus returns the current ceremony state.
	CeremonyStatus(ctx context.Context) (*CeremonyStatusResponse, error)

	// CeremonySignCSR submits a CSR for signing during or after the
	// ceremony.
	CeremonySignCSR(ctx context.Context, req *SignCSRInitRequest) (*SignCSRInitResponse, error)
}

// ---------------------------------------------------------------------------
// Credential operations
// ---------------------------------------------------------------------------

// CredentialClient manages named credentials using the configured
// sealing strategy. The interface surfaces both non-versioned
// (Submit/Strategy/Delete) and versioned (List/Rotate/RetrieveVersion/
// ListVersions/GCExpired) operations. All transports MUST provide
// real-wire implementations of every method — NotImplementedError
// returns are forbidden per platform CLAUDE.md "no stubs" policy.
type CredentialClient interface {
	// CredentialSubmit submits a named credential value.
	CredentialSubmit(ctx context.Context, req *CredentialSubmitRequest) error

	// CredentialStrategy returns the active credential management strategy.
	CredentialStrategy(ctx context.Context) (*CredentialStrategyResponse, error)

	// CredentialDelete removes a named credential and all of its
	// non-current historical versions.
	CredentialDelete(ctx context.Context, name string) error

	// CredentialList returns the names of every stored credential.
	// Values are never returned by enumeration.
	CredentialList(ctx context.Context, req *CredentialListRequest) (*CredentialListResponse, error)

	// CredentialRotate atomically replaces the current value of a
	// credential, optionally keeping the previous version retrievable
	// for a grace period.
	CredentialRotate(ctx context.Context, req *CredentialRotateRequest) (*CredentialRotateResponse, error)

	// CredentialSetRotationPolicy sets a credential's scheduled rotation
	// policy. The server refuses an invalid policy as an invalid argument.
	CredentialSetRotationPolicy(ctx context.Context, req *CredentialSetRotationPolicyRequest) error

	// CredentialRotationPolicy returns a credential's scheduled rotation
	// policy and the time of its next scheduled rotation.
	CredentialRotationPolicy(ctx context.Context, name string) (*CredentialRotationPolicyResponse, error)

	// CredentialMigrationConflicts lists the credentials whose node-local
	// copy in the old credentials/ layout differs from the replicated
	// record, sorted by name. No value is returned.
	CredentialMigrationConflicts(ctx context.Context) (*CredentialMigrationConflictsResponse, error)

	// CredentialResolveMigrationConflict settles one migration conflict by
	// import or discard. A name with no conflict is a not-found error; any
	// other resolution is an invalid argument.
	CredentialResolveMigrationConflict(ctx context.Context, req *CredentialResolveMigrationConflictRequest) error

	// CredentialRetrieveVersionBuffer returns the stored credential value
	// for a specific version in protected memory. Use version == 0 for the
	// current version. The caller owns the returned buffer and MUST Destroy
	// it on every path.
	CredentialRetrieveVersionBuffer(ctx context.Context, req *CredentialRetrieveVersionRequest) (*secure.Buffer, error)

	// CredentialListVersions returns the version history (current +
	// non-expired grace) for a credential. Values are never returned.
	CredentialListVersions(ctx context.Context, req *CredentialListVersionsRequest) (*CredentialListVersionsResponse, error)

	// CredentialGCExpired reaps historical versions whose grace
	// period has elapsed. Returns the count reaped.
	CredentialGCExpired(ctx context.Context, req *CredentialGCRequest) (*CredentialGCResponse, error)

	// CredentialStore persists a credential value under the given name.
	CredentialStore(ctx context.Context, name string, value []byte) error

	// CredentialRetrieveBuffer returns the credential value for the given
	// name in protected memory. For the manual strategy this blocks until
	// the credential is submitted or the context is cancelled. The caller
	// owns the returned buffer and MUST Destroy it on every path.
	CredentialRetrieveBuffer(ctx context.Context, name string) (*secure.Buffer, error)
}

// CredentialLifecycleClient carries the credential lifecycle verbs: soft
// delete, undelete, version destroy, metadata and describe.
//
// It is a separate interface from CredentialClient so that a transport built
// before these verbs existed still satisfies CredentialClient. A caller reaches
// it through Client.CredentialLifecycle, which returns a
// *CapabilityUnsupportedError rather than panicking when the transport does
// not carry it.
type CredentialLifecycleClient interface {
	// CredentialSoftDelete marks a credential deleted and keeps every
	// version. Reads of it are refused until it is undeleted or stored.
	CredentialSoftDelete(ctx context.Context, req *CredentialSoftDeleteRequest) error

	// CredentialUndelete makes a soft-deleted credential live again.
	CredentialUndelete(ctx context.Context, req *CredentialUndeleteRequest) error

	// CredentialDestroyVersions wipes the data of the named versions, or of
	// every retained version when none is named, keeping their numbers.
	CredentialDestroyVersions(ctx context.Context, req *CredentialDestroyVersionsRequest) error

	// CredentialSetMetadata replaces a credential's metadata.
	CredentialSetMetadata(ctx context.Context, req *CredentialSetMetadataRequest) error

	// CredentialDescribe returns a credential's version, delete and destroy
	// state and metadata. No value is returned.
	CredentialDescribe(ctx context.Context, req *CredentialDescribeRequest) (*CredentialDescribeResponse, error)
}

// ---------------------------------------------------------------------------
// Seal store operations
// ---------------------------------------------------------------------------

// SealStoreClient manages the node's sealed named-secret store. It is embedded only; every
// remote transport refuses each verb with *EmbeddedOnlyError (ruling 1234, EmbeddedOnlyOperations).
// On the embedded transport each call requires seal:store_manage.
type SealStoreClient interface {
	// SealStorePut stores a secret in the seal store.
	SealStorePut(ctx context.Context, req *SealStorePutRequest) error

	// SealStoreGet retrieves a secret from the seal store.
	SealStoreGet(ctx context.Context, req *SealStoreGetRequest) (*SealStoreGetResponse, error)

	// SealStoreDelete deletes a secret from the seal store.
	SealStoreDelete(ctx context.Context, req *SealStoreDeleteRequest) error

	// SealStoreList lists all stored secret names.
	SealStoreList(ctx context.Context) (*SealStoreListResponse, error)

	// SealStoreReseal reseals a secret with the current sealing key.
	SealStoreReseal(ctx context.Context, req *SealStoreResealRequest) error

	// SealStoreStatus returns the seal store status.
	SealStoreStatus(ctx context.Context) (*SealStoreStatusResponse, error)
}

// ---------------------------------------------------------------------------
// Tenant operations
// ---------------------------------------------------------------------------

// TenantClient manages multi-tenant operations and per-tenant barriers.
type TenantClient interface {
	// CreateTenant creates a new tenant.
	CreateTenant(ctx context.Context, req *CreateTenantRequest) (*CreateTenantResponse, error)

	// GetTenant retrieves a tenant by ID.
	GetTenant(ctx context.Context, tenantID string) (*GetTenantResponse, error)

	// ListTenants lists the tenants the caller may list, narrowed to
	// req.Status when it is set. A nil req is no filter. Against a server
	// older than the filter, which drops it, a filtered request is refused
	// with *CapabilityUnsupportedError (EnforceStatusFilter); the network
	// transports check it, embedded is the same build.
	ListTenants(ctx context.Context, req *ListTenantsRequest) (*ListTenantsResponse, error)

	// ListDeletedTenants returns one page of retired tenant ids with their
	// deletion records, in ascending id order.
	ListDeletedTenants(ctx context.Context, req *ListDeletedTenantsRequest) (*ListDeletedTenantsResponse, error)

	// ReconcileDeletedTenants removes, from the node serving the request, the
	// on-disk residue of every retired tenant id. It never removes a directory
	// a live tenant claims. It is node-local: in a cluster, run it against
	// each node.
	ReconcileDeletedTenants(ctx context.Context) (*ReconcileDeletedTenantsResponse, error)

	// DeleteTenant deletes a tenant.
	DeleteTenant(ctx context.Context, tenantID string) error

	// UpdateTenant applies a partial update to a tenant.
	UpdateTenant(ctx context.Context, req *UpdateTenantRequest) (*UpdateTenantResponse, error)

	// UpdateTenantQuotas sets the resource quotas for a tenant.
	UpdateTenantQuotas(ctx context.Context, req *UpdateTenantQuotasRequest) (*UpdateTenantQuotasResponse, error)

	// UpdateTenantEntitlements sets the feature entitlements for a tenant.
	UpdateTenantEntitlements(ctx context.Context, req *UpdateTenantEntitlementsRequest) (*UpdateTenantEntitlementsResponse, error)

	// SetTenantRegistration sets a tenant's account registration mode:
	// invite_only, open, or inherit (follow the node default). It needs
	// tenants:set_registration on the target; the system tenant is always
	// invite_only.
	SetTenantRegistration(ctx context.Context, req *SetTenantRegistrationRequest) (*TenantRegistration, error)

	// GetTenantRegistration reads a tenant's own registration mode and the
	// effective mode Register enforces (tenants:read on the target).
	GetTenantRegistration(ctx context.Context, tenantID string) (*TenantRegistration, error)

	// SetTenantEnrollment sets the enrollment settings the request names and
	// returns the settings as stored. It needs tenants:set_enrollment on the
	// target. A change that keeps losing to other writers is refused as
	// aborted, and nothing of it is stored.
	//
	// A remote transport sends a request that names both settings only to a
	// server whose capability report lists the cluster feature
	// enrollment-endorsement, which it reads first (admin:capabilities). To
	// another server, or when that read is denied, it returns a
	// *CapabilityUnsupportedError and sends nothing.
	SetTenantEnrollment(ctx context.Context, req *SetTenantEnrollmentRequest) (*TenantEnrollment, error)

	// GetTenantEnrollment reads a tenant's enrollment settings (tenants:read
	// on the target). A tenant that never set one reads its default.
	GetTenantEnrollment(ctx context.Context, tenantID string) (*TenantEnrollment, error)

	// SetTenantPlacementPolicy records req.Policy, a placement policy signed
	// by the tenant's own signer, as req.TenantID's: epoch 1 when it has
	// none, else the next epoch. It needs tenants:update on the tenant. A
	// refused policy is a typed *PlacementPolicyRefusedError,
	// *PlacementPolicyEpochConflictError, *PlacementPolicyTooFewNodesError
	// or *PlacementPolicyTenantMismatchError on every transport.
	SetTenantPlacementPolicy(ctx context.Context, req *SetTenantPlacementPolicyRequest) (*TenantPlacementPolicy, error)

	// GetTenantPlacementPolicy reads tenantID's current signed placement
	// policy (tenants:read on the tenant); Found is false when it has none.
	GetTenantPlacementPolicy(ctx context.Context, tenantID string) (*TenantPlacementPolicy, error)

	// AddTrustAnchors registers CA certificates as trust anchors of
	// req.TenantID, which must be the caller's own tenant: certificates
	// chaining to one may then be enrolled on, and log in as, that tenant's
	// accounts -- no other tenant's.
	AddTrustAnchors(ctx context.Context, req *AddTrustAnchorsRequest) (*TrustAnchorList, error)

	// ListTrustAnchors lists tenantID's trust anchors (the caller's own).
	ListTrustAnchors(ctx context.Context, tenantID string) (*TrustAnchorList, error)

	// RemoveTrustAnchor withdraws one of tenantID's trust anchors (the
	// caller's own) by fingerprint; it stops vouching for logins at once.
	RemoveTrustAnchor(ctx context.Context, tenantID, fingerprint string) error

	// TenantBarrierInit initializes a per-tenant barrier. A network transport
	// runs init/begin and init/complete on one connection, proving
	// possession of req.Signer's key (see TenantBarrierInitRequest.Signer).
	// Share material is never returned; for the Shamir strategy the response
	// counts the shares sealed to officers.
	TenantBarrierInit(ctx context.Context, req *TenantBarrierInitRequest) (*TenantBarrierInitResponse, error)

	// TenantBarrierSignedInitBegin is the first half of a two-phase signed
	// init, for a first admin whose key signs away from the connection: it
	// returns the barrier's init statement naming req.PublicKey and a
	// single-use reference. Sign the statement, then call
	// TenantBarrierSignedInitComplete before the reference lapses.
	TenantBarrierSignedInitBegin(ctx context.Context, req *TenantBarrierSignedInitBeginRequest) (*TenantBarrierSignedInitBeginResponse, error)

	// TenantBarrierSignedInitComplete redeems a begun statement with the
	// detached signature over it and initializes the barrier under the
	// signed statement.
	TenantBarrierSignedInitComplete(ctx context.Context, req *TenantBarrierSignedInitCompleteRequest) (*TenantBarrierInitResponse, error)

	// TenantBarrierUnseal unseals a per-tenant barrier using a single key.
	TenantBarrierUnseal(ctx context.Context, req *TenantBarrierUnsealRequest) error

	// TenantBarrierSeal seals a per-tenant barrier, returning it to the
	// sealed state and refusing further reads/writes until unsealed again.
	TenantBarrierSeal(ctx context.Context, req *TenantBarrierSealRequest) error

	// TenantBarrierStatus returns the current sealed/initialized state and
	// active strategy metadata for a per-tenant barrier.
	TenantBarrierStatus(ctx context.Context, req *TenantBarrierStatusRequest) (*TenantBarrierStatusResponse, error)

	// TenantBarrierOfficerRegister enrols a share holder for a tenant
	// barrier.
	TenantBarrierOfficerRegister(ctx context.Context, req *TenantOfficerRegisterRequest) (*OfficerRegisterResponse, error)

	// TenantBarrierOfficerList lists a tenant barrier's holders.
	TenantBarrierOfficerList(ctx context.Context, tenantID string) ([]*OfficerStatus, error)

	// TenantBarrierShareClaimBegin issues a claim nonce to a tenant holder.
	TenantBarrierShareClaimBegin(ctx context.Context, req *TenantShareClaimBeginRequest) (*ShareClaimBeginResponse, error)

	// TenantBarrierShareClaimComplete delivers a tenant holder's sealed
	// share envelope exactly once.
	TenantBarrierShareClaimComplete(ctx context.Context, req *TenantShareClaimCompleteRequest) (*ShareClaimCompleteResponse, error)

	// TenantBarrierQuorumBegin issues a tenant holder's quorum challenge.
	TenantBarrierQuorumBegin(ctx context.Context, req *TenantQuorumBeginRequest) (*QuorumChallenge, error)

	// TenantBarrierQuorumSubmit submits one authenticated tenant holder's
	// share toward the open round for op (unseal, seal or rekey).
	TenantBarrierQuorumSubmit(ctx context.Context, req *TenantQuorumSubmitRequest) (*QuorumOutcome, error)

	// TenantBarrierRekeyStart opens a rekey round on a tenant barrier.
	TenantBarrierRekeyStart(ctx context.Context, req *TenantRekeyStartRequest) (*QuorumRound, error)

	// TenantBarrierOfficerRevoke revokes a tenant holder through a
	// quorum-gated rekey.
	TenantBarrierOfficerRevoke(ctx context.Context, req *TenantOfficerRevokeRequest) (*QuorumRound, error)
}

// ---------------------------------------------------------------------------
// Composite client interface
// ---------------------------------------------------------------------------

// Client combines transport lifecycle with all typed service interfaces.
// All concrete transports implement this composite interface.
type Client interface {
	Transport
	KVClient
	AdminClient
	MVCCClient
	TransactionClient
	BatchClient
	WatchClient
	LeaseClient
	LockClient
	IndexClient
	TimeSeriesClient
	VectorClient
	VlogClient
	UserClient
	RoleClient
	GroupClient
	CertClient
	DEKClient
	BarrierClient
	DatabaseClient
	CeremonyClient
	CollectionClient
	CredentialClient
	CredentialLifecycleClient
	BackupClient
	RebalanceClient
	SealStoreClient
	TenantClient
	VolumePoolClient
}
