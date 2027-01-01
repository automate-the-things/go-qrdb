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

// Package service provides the QRDB service layer that encapsulates business
// logic and provides a clean separation between public API interfaces and the
// underlying QuicRaft host operations.
package service

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/capabilities"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterenroll"
	"github.com/jeremyhahn/go-qrdb/pkg/compaction"
	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/raftadmin"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// KVServicer provides KV data-plane operations with linearizable reads
// and writes.
//
// Implementations exist for several engines — Raft consensus, MVCC, and a
// direct storage backend — so the doc comments below describe the guarantee,
// not the mechanism. Each implementation states how it achieves it.
//
// A failed write does not say by itself whether anything was stored, and a
// caller that reconciles state asks rather than guessing:
//
//	errors.Is(err, ErrNotStored)      // proven not stored; safe to un-account
//	errors.Is(err, ErrOutcomeUnknown) // may have committed
//
// An error carrying neither marker is UNKNOWN. See write_outcome.go for why
// that is the default rather than the other way round.
type KVServicer interface {
	// Put stores a key-value pair.
	Put(ctx context.Context, key string, value []byte) error

	// PutIfAbsent atomically stores value under key only if key does not
	// already exist. It reports stored=true when this call created the key and
	// stored=false, with a nil error, when the key already existed — in which
	// case the store is unchanged. A non-nil error means the outcome is
	// unknown and the caller must not assume either way.
	//
	// This is the only write on this interface with a defined outcome under
	// concurrency. Put always overwrites, and a caller performing Get-then-Put
	// has a window between the two in which another caller can interleave, so
	// both observe "absent" and both write. Anything that must happen exactly
	// once — consuming a single-use token, claiming a name, electing one
	// winner — requires this.
	//
	// Every engine implements it natively: Raft evaluates the condition inside
	// the state machine so replicas cannot diverge, MVCC uses a transaction,
	// and the backend-storage engine uses its own atomic primitive.
	PutIfAbsent(ctx context.Context, key string, value []byte) (stored bool, err error)

	// CompareAndDelete atomically removes key only when its stored value
	// still equals expected, reporting whether this call removed it. It is
	// the release half of PutIfAbsent: an unguarded delete can un-decide what
	// a guarded create decided (go-qrdb#41).
	CompareAndDelete(ctx context.Context, key string, expected []byte) (deleted bool, err error)

	// CompareAndSwap atomically replaces key's value with next only when its
	// stored value still equals expected, reporting whether this call replaced
	// it. An absent key is left absent — a swap is not a create. It is the
	// edit half of the guarded set PutIfAbsent and CompareAndDelete began
	// (go-qrdb#56).
	CompareAndSwap(ctx context.Context, key string, expected, next []byte) (swapped bool, err error)

	// Get retrieves a value by key with a linearizable read.
	Get(ctx context.Context, key string) ([]byte, error)

	// Delete removes a key through Raft consensus.
	Delete(ctx context.Context, key string) error

	// List returns sorted keys matching the given prefix with a
	// linearizable read. An empty prefix returns all keys.
	//
	// It is the USER-FACING enumeration and applies the internal-key
	// discovery guard (see internal_keys.go): a subsystem's private keys are
	// removed from the results unless the requested prefix lies inside a
	// namespace whose owner reads its records back this way. A caller that
	// needs to see everything under a prefix must say so with ListAll.
	List(ctx context.Context, prefix string) ([]string, error)

	// ListAll returns sorted keys matching the given prefix WITHOUT the
	// internal-key discovery guard, so a subsystem's private keys are
	// included. An empty prefix returns every key in the store.
	//
	// It exists because the guard is a property of the user-facing surface
	// and some callers are not users. A database teardown must delete the
	// time-series points, metric index and retention records the dropped
	// database owns; those keys are internal, their prefixes are not inside
	// a namespace the guard waives, and List therefore returns an EMPTY list
	// for them -- so a reclamation built on List reported success over data
	// it had not touched (go-qrdb#412). The name is deliberately distinct
	// rather than a flag on List, because the failure mode was a filtered
	// implementation silently satisfying an interface that asked for an
	// unfiltered one.
	//
	// It grants no capability the guard did not already concede.
	// SkipInternalKeyFilter already serves a caller that names a reserved
	// prefix outright, Get already reads any key by name, and the guard's
	// own documentation calls it a discovery guard rather than a
	// confidentiality boundary -- confidentiality between principals is the
	// authorization layer's job (pkg/auth/middleware). What ListAll changes
	// is that the bypass is now NAMED, so a reviewer can see which callers
	// take it. Data-plane request handlers must call List.
	ListAll(ctx context.Context, prefix string) ([]string, error)

	// Scan returns all key-value pairs matching the given prefix
	// using a PrefixQuery for compatibility with the FastStateMachine.
	Scan(ctx context.Context, prefix string) (map[string][]byte, error)

	// GetStale retrieves a value by key from the local state machine
	// without Raft coordination. Returns potentially stale data but
	// with sub-millisecond latency. Returns KeyNotFoundError when the
	// key does not exist.
	GetStale(ctx context.Context, key string) ([]byte, error)

	// ListStale returns sorted keys matching the given prefix from the
	// local state machine without Raft coordination. Returns potentially
	// stale data but with sub-millisecond latency.
	ListStale(ctx context.Context, prefix string) ([]string, error)

	// ScanStale returns all key-value pairs matching the given prefix
	// from the local state machine without Raft coordination. Returns
	// potentially stale data but with sub-millisecond latency.
	ScanStale(ctx context.Context, prefix string) (map[string][]byte, error)

	// PutWithMode stores a key-value pair with the specified write
	// durability: Sync (quorum), WALDurable (served exactly like Sync), or
	// Batched (aggregated writes).
	PutWithMode(ctx context.Context, key string, value []byte, mode writemode.Mode) error

	// DeleteWithMode removes a key with the specified write durability: Sync
	// (quorum), WALDurable (served exactly like Sync), or Batched (aggregated
	// writes).
	DeleteWithMode(ctx context.Context, key string, mode writemode.Mode) error

	// GetWithConsistency retrieves a value by key with the specified
	// consistency level. Strong uses full Raft consensus, Linearizable
	// uses ReadIndex optimization, and Eventual reads from the local
	// state machine.
	GetWithConsistency(ctx context.Context, key string, opts consistency.ReadOptions) ([]byte, error)

	// ListWithConsistency returns sorted keys matching the prefix with
	// the specified consistency level. An empty prefix returns all keys.
	ListWithConsistency(ctx context.Context, prefix string, opts consistency.ReadOptions) ([]string, error)

	// ScanWithConsistency returns all key-value pairs matching the
	// prefix with the specified consistency level.
	ScanWithConsistency(ctx context.Context, prefix string, opts consistency.ReadOptions) (map[string][]byte, error)

	// ExistsWithConsistency checks whether a key exists with the
	// specified consistency level. Returns true when the key is present
	// and false when it is not found.
	ExistsWithConsistency(ctx context.Context, key string, opts consistency.ReadOptions) (bool, error)

	// PutEntity stores a typed entity with consistency and write mode options.
	PutEntity(ctx context.Context, req *PutEntityRequest) (*PutEntityResponse, error)

	// GetEntity retrieves a typed entity with consistency options.
	GetEntity(ctx context.Context, req *GetEntityRequest) (*GetEntityResponse, error)

	// DeleteEntity removes a typed entity with consistency options.
	DeleteEntity(ctx context.Context, req *DeleteEntityRequest) (*DeleteEntityResponse, error)

	// ListEntities returns a paginated list of entity keys for a given type.
	ListEntities(ctx context.Context, req *ListEntitiesRequest) (*ListEntitiesResponse, error)
}

// AdminServicer provides cluster control-plane operations for health
// monitoring, membership management, and operational tasks.
type AdminServicer interface {
	// Health returns the current health status of the host.
	Health(ctx context.Context) (*HealthStatus, error)

	// Status returns detailed status information about the host
	// and all loaded shards.
	Status(ctx context.Context) (*StatusInfo, error)

	// Peers returns the peer membership for all loaded shards.
	Peers(ctx context.Context) (*PeersInfo, error)

	// AddMember adds a new replica to the specified shard. identity is the
	// replica's Raft member identity (spki:<sha256-hex>) or "": empty means
	// the identity go-quicraft has already committed for the replica or its
	// host, and is refused with a *MemberIdentityError for a node no
	// committed membership names. A non-empty identity that contradicts a
	// committed one is refused the same way.
	AddMember(ctx context.Context, shardID, replicaID uint64, raftAddr, identity string) error

	// RemoveMember removes a replica from the specified shard.
	RemoveMember(ctx context.Context, shardID, replicaID uint64) error

	// RequestSnapshot triggers an asynchronous snapshot for the
	// specified shard.
	RequestSnapshot(ctx context.Context, shardID uint64) error

	// Drain transitions the host into drain mode where new proposals
	// and reads are rejected while in-flight operations complete.
	Drain(ctx context.Context) error

	// Capabilities returns the compile-time feature set of the QRDB
	// binary, indicating which optional services are available.
	Capabilities(ctx context.Context) (*capabilities.Capabilities, error)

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

	// NodeCompaction returns the platform's node-keyspace compaction
	// policy, nil when none is set. System tenant only.
	NodeCompaction(ctx context.Context) (*compaction.Policy, error)

	// SetNodeCompaction sets the platform's node-keyspace compaction
	// policy; nil or an off policy removes it. System tenant only.
	SetNodeCompaction(ctx context.Context, policy *compaction.Policy) error
}

// HealthStatus describes the aggregate health of the host.
type HealthStatus struct {
	// Status is the health verdict: "ok", "degraded", "sealed", or "unhealthy".
	Status string

	// Leader is true when the local replica is the leader for any shard.
	Leader bool

	// DiagnosticsDropped is the process-wide count of go-quicraft library
	// log records dropped since the process started because the slog
	// handler installed through slog.SetDefault was not keeping up with
	// the library's bounded diagnostics queue (go-quicraft 0.18's fix for
	// a blocking handler costing a goroutine per record). A rising count
	// means the handler is blocking or far slower than the process logs;
	// it does not affect Status.
	DiagnosticsDropped uint64
}

// StatusInfo provides detailed host and shard status information.
type StatusInfo struct {
	// NodeID is the unique host identifier.
	NodeID string

	// RaftAddress is the host's Raft network address.
	RaftAddress string

	// IsLeader is true when the local replica is the leader for any shard.
	IsLeader bool

	// LeaderID is the leader's replica ID for the primary shard.
	LeaderID uint64

	// ShardCount is the number of shards loaded on this host.
	ShardCount int

	// IsDraining is true when the host is in drain mode.
	IsDraining bool

	// Shards contains per-shard status information.
	Shards []quicraft.ShardInfo
}

// PeerInfo describes a single peer in a shard.
type PeerInfo struct {
	// ReplicaID is the peer's replica identifier.
	ReplicaID uint64

	// Address is the peer's Raft network address.
	Address string

	// IsLeader is true when this peer is the current leader.
	IsLeader bool
}

// ShardPeers describes the membership of a single shard.
type ShardPeers struct {
	// ShardID is the shard's unique identifier.
	ShardID uint64

	// LeaderID is the current leader's replica ID. 0 if unknown.
	LeaderID uint64

	// Peers contains all known members of the shard.
	Peers []PeerInfo
}

// PeersInfo contains the peer membership for all loaded shards.
type PeersInfo struct {
	// Shards contains per-shard membership information.
	Shards []ShardPeers
}

// Host is the data host: what the data services require of a node host to
// propose, read and resolve leadership. It carries no go-quicraft engine type
// in its method set; the Raft-admin operations (membership, snapshots, shard
// start and stop, drain, node-host info) are raftadmin.Host, and a consumer
// that drives both takes an AdminHost.
type Host interface {
	// ID returns the unique host identifier string.
	ID() string

	// RaftAddress returns the host's Raft network address.
	RaftAddress() string

	// NodeIdentity returns this host's own Raft member identity, or "" for
	// a host without a transport, which admits members without one.
	NodeIdentity() string

	// SyncPropose proposes a command through Raft consensus and waits
	// for it to be applied.
	SyncPropose(ctx context.Context, shardID uint64, cmd []byte) (sm.Result, error)

	// SyncRead performs a linearizable read against the state machine.
	SyncRead(ctx context.Context, shardID uint64, query interface{}) (interface{}, error)

	// ProposeWithMode proposes a write with the specified durability mode. In
	// every mode it returns the state machine's result, once the entry is
	// applied: a write whose WriteGuard was refused is known only from that
	// result. WALDurable is served exactly like Sync (see writemode).
	ProposeWithMode(ctx context.Context, shardID uint64, cmd []byte, mode writemode.Mode) (sm.Result, error)

	// StaleRead reads from the local state machine without Raft coordination.
	// Returns potentially stale data but with sub-millisecond latency.
	StaleRead(ctx context.Context, shardID uint64, query interface{}) (interface{}, error)

	// ReadWithConsistency performs a read with the specified consistency level.
	// Strong: full Raft consensus. Linearizable: ReadIndex optimization.
	// Eventual: local stale read. FollowerRead: ReadIndex on any node.
	ReadWithConsistency(ctx context.Context, shardID uint64, query interface{}, opts consistency.ReadOptions) (interface{}, error)

	// FollowerRead reads from the local state machine after confirming the
	// node has applied up to the committed index via ReadIndex. Allows any
	// node (leader or follower) to serve reads without forwarding to the
	// leader, providing stronger guarantees than StaleRead with lower
	// latency than requiring the leader to execute the query itself.
	FollowerRead(ctx context.Context, shardID uint64, query interface{}) (interface{}, error)

	// LeaderID returns the current leader's replica ID for the shard
	// and whether a leader is known. Returns 0, false, error if the shard
	// does not exist.
	LeaderID(shardID uint64) (uint64, bool, error)

	// Close gracefully shuts down the host and all its Raft groups.
	Close() error
}

// AdminHost is a node host seen whole: its data host and its Raft-admin host.
// The admin, rebalance and lifecycle consumers that both read through Raft and
// change membership or shards take it; a consumer that needs one half takes
// that half.
type AdminHost interface {
	Host
	raftadmin.Host
}

// KVServiceOption configures KVService at construction time.
type KVServiceOption func(*KVService)

// KVService implements KVServicer backed by a QuicRaft host. Values are
// stored and returned verbatim as opaque byte slices. Callers that require
// typed serialization (e.g., msgpack or JSON marshaling of structs) must
// encode/decode themselves before calling Put and after calling Get;
// KVService makes no assumptions about value encoding.
type KVService struct {
	host    Host
	shardID uint64
}

// NewKVService creates a new KVServicer that operates on the specified shard.
// Optional KVServiceOption values configure additional behavior at construction time.
func NewKVService(host Host, shardID uint64, opts ...KVServiceOption) KVServicer {
	svc := &KVService{
		host:    host,
		shardID: shardID,
	}
	for _, opt := range opts {
		opt(svc)
	}
	return svc
}

// Put stores a key-value pair through Raft consensus. The command is encoded
// using the KV wire protocol and proposed to the shard's Raft group. The
// value is stored verbatim; no codec transformation is applied.
func (s *KVService) Put(ctx context.Context, key string, value []byte) error {
	cmd, err := kv.EncodePut([]byte(key), value)
	if err != nil {
		return &EncodeRequestError{Err: err}
	}
	if cmd, err = upgradeProbeCommand(s.host, s.shardID, key, value, cmd); err != nil {
		return &EncodeRequestError{Err: err}
	}
	result, err := propose(ctx, s.host, s.shardID, cmd)
	if err != nil {
		return translateProposeError(err)
	}
	// Surface a state-machine-encoded application error (e.g. a unique-index
	// violation that rejected the write without stalling consensus).
	if resultErr := checkResultError(result); resultErr != nil {
		return resultErr
	}
	return nil
}

// PutIfAbsent stores value under key only when the key is absent, through Raft
// consensus.
//
// The condition is evaluated inside the state machine, at this entry's position
// in the committed log, so every replica decides identically from identical
// state. It deliberately does NOT read first and then propose a plain Put: that
// is two operations with a window between them, and two proposers racing would
// both observe "absent" and both write.
//
// A declined write is a successful application — the state machine reports
// kv.ResultNotStored rather than an error — so consensus is never stalled by
// losing the race.
func (s *KVService) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	cmd, err := kv.EncodePutIfAbsent([]byte(key), value)
	if err != nil {
		return false, &EncodeRequestError{Err: err}
	}
	result, err := propose(ctx, s.host, s.shardID, cmd)
	if err != nil {
		return false, translateProposeError(err)
	}
	if resultErr := checkResultError(result); resultErr != nil {
		return false, resultErr
	}
	return result.Value == kv.ResultStored, nil
}

// CompareAndDelete removes key only when its stored value still equals
// expected, with the comparison evaluated inside the state machine at this
// entry's position in the committed log — so every replica decides
// identically from identical state.
//
// It deliberately does NOT read first and then propose a plain Delete: that
// is two operations with a window between them, and in that window another
// caller can legitimately claim the key, so the delete would remove a value
// this caller never observed.
//
// A refused delete is a successful application — the state machine reports
// protocol.ResultNotDeleted rather than an error — so consensus is never
// stalled by losing the race.
func (s *KVService) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	cmd, err := protocol.EncodeCompareAndDelete([]byte(key), expected)
	if err != nil {
		return false, &EncodeRequestError{Err: err}
	}
	result, err := propose(ctx, s.host, s.shardID, cmd)
	if err != nil {
		return false, translateProposeError(err)
	}
	if resultErr := checkResultError(result); resultErr != nil {
		return false, resultErr
	}
	return result.Value == protocol.ResultDeleted, nil
}

// CompareAndSwap replaces key's value with next only when its stored value
// still equals expected, evaluated inside the state machine. See
// kvstore.AtomicKVStore.CompareAndSwap for why an absent key is not created.
func (s *KVService) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	cmd, err := protocol.EncodeCompareAndSwap([]byte(key), expected, next)
	if err != nil {
		return false, &EncodeRequestError{Err: err}
	}
	result, err := propose(ctx, s.host, s.shardID, cmd)
	if err != nil {
		return false, translateProposeError(err)
	}
	if resultErr := checkResultError(result); resultErr != nil {
		return false, resultErr
	}
	return result.Value == protocol.ResultSwapped, nil
}

// SwapErasingHistory replaces the record of a named data key and removes its
// earlier revisions in one command; the state machine refuses any other key.
// It is neither part of KVServicer nor a method of KVService, so no transport
// or SDK client reaches it. Until every member of the shard can apply the
// command it refuses with *feature.NotActiveError and proposes nothing. A svc
// other than a *KVService is refused with kvstore.ErrHistoryEraseUnsupported.
func SwapErasingHistory(ctx context.Context, svc KVServicer, key string, expected, next []byte) (bool, error) {
	s, ok := svc.(*KVService)
	if !ok {
		return false, kvstore.ErrHistoryEraseUnsupported
	}
	if gated, ok := s.host.(FeatureGatedHost); ok && !gated.FeatureEnabled(s.shardID, featuregate.KeyHistoryErase) {
		return false, &feature.NotActiveError{Feature: featuregate.KeyHistoryErase, ShardID: s.shardID}
	}
	cmd, err := protocol.EncodeSwapErasingHistory([]byte(key), expected, next)
	if err != nil {
		return false, &EncodeRequestError{Err: err}
	}
	result, err := propose(ctx, s.host, s.shardID, cmd)
	if err != nil {
		return false, translateProposeError(err)
	}
	if resultErr := checkResultError(result); resultErr != nil {
		return false, resultErr
	}
	return result.Value == protocol.ResultSwapped, nil
}

// Get retrieves a value by key with a linearizable read through the Raft
// consensus layer. Returns KeyNotFoundError when the key does not exist.
// The value is returned verbatim; no codec transformation is applied.
func (s *KVService) Get(ctx context.Context, key string) ([]byte, error) {
	result, err := s.host.SyncRead(ctx, s.shardID, []byte(key))
	if err != nil {
		return nil, s.translateReadError(err)
	}
	// keyIsAbsent, not result == nil: see its doc comment and
	// go-quicraft#73.
	if keyIsAbsent(result) {
		return nil, &ReadError{Err: &KeyNotFoundError{Key: key}}
	}

	data, ok := result.([]byte)
	if !ok {
		return nil, &ReadError{Err: &unexpectedResultTypeError{}}
	}

	return data, nil
}

// Delete removes a key through Raft consensus. The command is encoded
// using the KV wire protocol and proposed to the shard's Raft group.
func (s *KVService) Delete(ctx context.Context, key string) error {
	cmd, err := kv.EncodeDelete([]byte(key))
	if err != nil {
		return &EncodeRequestError{Err: err}
	}
	result, err := propose(ctx, s.host, s.shardID, cmd)
	if err != nil {
		return translateProposeError(err)
	}
	// The state machine encodes a not-configured subsystem into the RESULT
	// rather than returning it to Raft, so discarding the result reports a
	// missing subsystem as success (go-qrdb#62).
	if resultErr := checkResultError(result); resultErr != nil {
		return resultErr
	}
	return nil
}

func (s *KVService) DeleteRange(ctx context.Context, start, end []byte) error {
	if gated, ok := s.host.(FeatureGatedHost); ok && !gated.FeatureEnabled(s.shardID, featuregate.RangeDelete) {
		return &feature.NotActiveError{Feature: featuregate.RangeDelete, ShardID: s.shardID}
	}
	cmd, err := protocol.EncodeDeleteRange(start, end)
	if err != nil {
		return &EncodeRequestError{Err: err}
	}
	result, err := propose(ctx, s.host, s.shardID, cmd)
	if err != nil {
		return translateProposeError(err)
	}
	if resultErr := checkResultError(result); resultErr != nil {
		return resultErr
	}
	return nil
}

// List returns sorted keys matching the given prefix with a linearizable
// read. An empty prefix returns all user keys: keys in the internal namespace
// (see IsInternalKey) are excluded from the results.
func (s *KVService) List(ctx context.Context, prefix string) ([]string, error) {
	result, err := s.host.SyncRead(ctx, s.shardID, kv.ListQuery{Prefix: prefix})
	if err != nil {
		return nil, s.translateReadError(err)
	}
	if result == nil {
		return nil, nil
	}

	keys, ok := result.([]string)
	if !ok {
		return nil, &ReadError{Err: &unexpectedResultTypeError{}}
	}

	return FilterInternalKeys(keys, prefix), nil
}

// ListAll returns sorted keys matching the given prefix with a linearizable
// read and WITHOUT the internal-key discovery guard. See KVServicer.ListAll
// for why it exists and who may call it.
func (s *KVService) ListAll(ctx context.Context, prefix string) ([]string, error) {
	result, err := s.host.SyncRead(ctx, s.shardID, kv.ListQuery{Prefix: prefix})
	if err != nil {
		return nil, s.translateReadError(err)
	}
	if result == nil {
		return nil, nil
	}

	keys, ok := result.([]string)
	if !ok {
		return nil, &ReadError{Err: &unexpectedResultTypeError{}}
	}

	return keys, nil
}

// Scan returns all key-value pairs matching the given prefix. Uses a
// PrefixQuery for compatibility with the basic FastStateMachine. Internal
// keys in the internal namespace are excluded from the results unless the
// prefix itself lies inside a namespace whose owning subsystem enumerates it.
func (s *KVService) Scan(ctx context.Context, prefix string) (map[string][]byte, error) {
	query := &statemachine.PrefixQuery{
		Prefix: []byte(prefix),
		Limit:  0,
	}
	result, err := s.host.SyncRead(ctx, s.shardID, query)
	if err != nil {
		return nil, s.translateReadError(err)
	}
	if result == nil {
		return nil, nil
	}
	data, ok := result.(map[string][]byte)
	if !ok {
		return nil, &ReadError{Err: &unexpectedResultTypeError{}}
	}
	return FilterInternalMap(data, prefix), nil
}

// GetStale retrieves a value by key from the local state machine without
// Raft coordination. Returns potentially stale data but with sub-millisecond
// latency. Returns KeyNotFoundError when the key does not exist. The value
// is returned verbatim; no codec transformation is applied.
func (s *KVService) GetStale(ctx context.Context, key string) ([]byte, error) {
	result, err := s.host.StaleRead(ctx, s.shardID, []byte(key))
	if err != nil {
		return nil, s.translateReadError(err)
	}
	// keyIsAbsent, not result == nil: see its doc comment and
	// go-quicraft#73.
	if keyIsAbsent(result) {
		return nil, &ReadError{Err: &KeyNotFoundError{Key: key}}
	}

	data, ok := result.([]byte)
	if !ok {
		return nil, &ReadError{Err: &unexpectedResultTypeError{}}
	}

	return data, nil
}

// ListStale returns sorted keys matching the given prefix from the local
// state machine without Raft coordination. Returns potentially stale data
// but with sub-millisecond latency.
func (s *KVService) ListStale(ctx context.Context, prefix string) ([]string, error) {
	result, err := s.host.StaleRead(ctx, s.shardID, kv.ListQuery{Prefix: prefix})
	if err != nil {
		return nil, s.translateReadError(err)
	}
	if result == nil {
		return nil, nil
	}

	keys, ok := result.([]string)
	if !ok {
		return nil, &ReadError{Err: &unexpectedResultTypeError{}}
	}

	return FilterInternalKeys(keys, prefix), nil
}

// ScanStale returns all key-value pairs matching the given prefix from the
// local state machine without Raft coordination. Returns potentially stale
// data but with sub-millisecond latency.
func (s *KVService) ScanStale(ctx context.Context, prefix string) (map[string][]byte, error) {
	query := &statemachine.PrefixQuery{
		Prefix: []byte(prefix),
		Limit:  0,
	}
	result, err := s.host.StaleRead(ctx, s.shardID, query)
	if err != nil {
		return nil, s.translateReadError(err)
	}
	if result == nil {
		return nil, nil
	}
	data, ok := result.(map[string][]byte)
	if !ok {
		return nil, &ReadError{Err: &unexpectedResultTypeError{}}
	}
	return FilterInternalMap(data, prefix), nil
}

// ---------------------------------------------------------------------------
// Write mode operations
// ---------------------------------------------------------------------------

// PutWithMode stores a key-value pair with the specified write durability.
// The command is encoded using the KV wire protocol and proposed to the
// shard's Raft group via ProposeWithMode. The value is stored verbatim;
// no codec transformation is applied.
func (s *KVService) PutWithMode(ctx context.Context, key string, value []byte, mode writemode.Mode) error {
	cmd, err := kv.EncodePut([]byte(key), value)
	if err != nil {
		return &EncodeRequestError{Err: err}
	}
	result, err := proposeWithMode(ctx, s.host, s.shardID, cmd, mode)
	if err != nil {
		return translateProposeError(err)
	}
	// The state machine encodes a not-configured subsystem into the RESULT
	// rather than returning it to Raft, so discarding the result reports a
	// missing subsystem as success (go-qrdb#62).
	if resultErr := checkResultError(result); resultErr != nil {
		return resultErr
	}
	return nil
}

// DeleteWithMode removes a key with the specified write durability. The
// command is encoded using the KV wire protocol and proposed to the shard's
// Raft group via ProposeWithMode.
func (s *KVService) DeleteWithMode(ctx context.Context, key string, mode writemode.Mode) error {
	cmd, err := kv.EncodeDelete([]byte(key))
	if err != nil {
		return &EncodeRequestError{Err: err}
	}
	result, err := proposeWithMode(ctx, s.host, s.shardID, cmd, mode)
	if err != nil {
		return translateProposeError(err)
	}
	// The state machine encodes a not-configured subsystem into the RESULT
	// rather than returning it to Raft, so discarding the result reports a
	// missing subsystem as success (go-qrdb#62).
	if resultErr := checkResultError(result); resultErr != nil {
		return resultErr
	}
	return nil
}

// ---------------------------------------------------------------------------
// Consistency-level read operations
// ---------------------------------------------------------------------------

// GetWithConsistency retrieves a value by key with the specified consistency
// level. Returns KeyNotFoundError when the key does not exist. The value is
// returned verbatim; no codec transformation is applied.
func (s *KVService) GetWithConsistency(ctx context.Context, key string, opts consistency.ReadOptions) ([]byte, error) {
	result, err := s.host.ReadWithConsistency(ctx, s.shardID, []byte(key), opts)
	if err != nil {
		return nil, s.translateReadError(err)
	}
	// keyIsAbsent, not result == nil: see its doc comment and
	// go-quicraft#73.
	if keyIsAbsent(result) {
		return nil, &ReadError{Err: &KeyNotFoundError{Key: key}}
	}

	data, ok := result.([]byte)
	if !ok {
		return nil, &ReadError{Err: &unexpectedResultTypeError{}}
	}

	return data, nil
}

// ListWithConsistency returns sorted keys matching the given prefix with
// the specified consistency level. An empty prefix returns all user keys.
// Keys in the internal namespace (see IsInternalKey) are excluded from the
// results.
func (s *KVService) ListWithConsistency(ctx context.Context, prefix string, opts consistency.ReadOptions) ([]string, error) {
	result, err := s.host.ReadWithConsistency(ctx, s.shardID, kv.ListQuery{Prefix: prefix}, opts)
	if err != nil {
		return nil, s.translateReadError(err)
	}
	if result == nil {
		return nil, nil
	}

	keys, ok := result.([]string)
	if !ok {
		return nil, &ReadError{Err: &unexpectedResultTypeError{}}
	}

	return FilterInternalKeys(keys, prefix), nil
}

// ScanWithConsistency returns all key-value pairs matching the given prefix
// with the specified consistency level. Keys in the internal namespace are
// excluded from the results unless the prefix itself lies inside a namespace
// whose owning subsystem enumerates it.
func (s *KVService) ScanWithConsistency(ctx context.Context, prefix string, opts consistency.ReadOptions) (map[string][]byte, error) {
	query := &statemachine.PrefixQuery{
		Prefix: []byte(prefix),
		Limit:  0,
	}
	result, err := s.host.ReadWithConsistency(ctx, s.shardID, query, opts)
	if err != nil {
		return nil, s.translateReadError(err)
	}
	if result == nil {
		return nil, nil
	}
	data, ok := result.(map[string][]byte)
	if !ok {
		return nil, &ReadError{Err: &unexpectedResultTypeError{}}
	}
	return FilterInternalMap(data, prefix), nil
}

// ExistsWithConsistency checks whether a key exists with the specified
// consistency level. Returns true when the key is present and false when
// it is not found. Other errors are propagated to the caller.
func (s *KVService) ExistsWithConsistency(ctx context.Context, key string, opts consistency.ReadOptions) (bool, error) {
	result, err := s.host.ReadWithConsistency(ctx, s.shardID, []byte(key), opts)
	if err != nil {
		var knf *KeyNotFoundError
		if errors.As(err, &knf) {
			return false, nil
		}
		// Check for the upstream kv.KeyNotFoundError as well.
		var kvKnf *kv.KeyNotFoundError
		if errors.As(err, &kvKnf) {
			return false, nil
		}
		return false, s.translateReadError(err)
	}
	// keyIsAbsent, not result != nil: see its doc comment and
	// go-quicraft#73.
	return !keyIsAbsent(result), nil
}

// ---------------------------------------------------------------------------
// Entity operations
// ---------------------------------------------------------------------------

// PutEntity stores a typed entity through Raft consensus. The entity key is
// constructed as "{entityType}/{id}" and the data is stored via the basic
// Put operation. WriteMode and Consistency are captured for future phases.
func (s *KVService) PutEntity(ctx context.Context, req *PutEntityRequest) (*PutEntityResponse, error) {
	if err := validateEntityWrite(req.EntityType, req.ID, req.Data); err != nil {
		return nil, err
	}

	key := EntityKey(req.EntityType, req.ID)
	if err := s.Put(ctx, key, req.Data); err != nil {
		return nil, err
	}

	now := time.Now().UnixNano()
	return &PutEntityResponse{
		Version:   1,
		Revision:  1,
		Timestamp: now,
	}, nil
}

// GetEntity retrieves a typed entity with a linearizable read. The entity
// key is constructed as "{entityType}/{id}" and looked up via the basic
// Get operation. Returns KeyNotFoundError when the entity does not exist.
func (s *KVService) GetEntity(ctx context.Context, req *GetEntityRequest) (*GetEntityResponse, error) {
	if req.EntityType == "" {
		return nil, &EntityEmptyTypeError{}
	}
	if req.ID == "" {
		return nil, &EntityEmptyIDError{EntityType: req.EntityType}
	}

	key := EntityKey(req.EntityType, req.ID)
	data, err := s.Get(ctx, key)
	if err != nil {
		return nil, err
	}

	now := time.Now().UnixNano()
	return &GetEntityResponse{
		Data:      data,
		Version:   1,
		Revision:  1,
		Timestamp: now,
	}, nil
}

// DeleteEntity removes a typed entity through Raft consensus. The entity
// key is constructed as "{entityType}/{id}" and removed via the basic
// Delete operation.
func (s *KVService) DeleteEntity(ctx context.Context, req *DeleteEntityRequest) (*DeleteEntityResponse, error) {
	if req.EntityType == "" {
		return nil, &EntityEmptyTypeError{}
	}
	if req.ID == "" {
		return nil, &EntityEmptyIDError{EntityType: req.EntityType}
	}

	key := EntityKey(req.EntityType, req.ID)
	if err := s.Delete(ctx, key); err != nil {
		return nil, err
	}

	return &DeleteEntityResponse{
		Deleted:  true,
		Revision: 1,
	}, nil
}

// ListEntities returns a paginated list of entity keys for a given type.
// The entity type prefix is constructed as "{entityType}/" and listed via
// the basic List operation. Results are paginated using page token and
// page size. The page token is the last key from the previous page encoded
// as an offset index.
func (s *KVService) ListEntities(ctx context.Context, req *ListEntitiesRequest) (*ListEntitiesResponse, error) {
	if req.EntityType == "" {
		return nil, &EntityEmptyTypeError{}
	}

	prefix := entityPrefix(req.EntityType)
	if req.Prefix != "" {
		prefix += req.Prefix
	}

	allKeys, err := s.List(ctx, prefix)
	if err != nil {
		return nil, err
	}

	// Strip the entity type prefix from returned keys so callers
	// receive entity IDs rather than full storage keys.
	typePrefix := entityPrefix(req.EntityType)
	stripped := make([]string, 0, len(allKeys))
	for _, k := range allKeys {
		stripped = append(stripped, strings.TrimPrefix(k, typePrefix))
	}

	totalCount := int64(len(stripped))

	// Apply page token (offset-based).
	startIdx := 0
	if req.PageToken != "" {
		offset, parseErr := strconv.Atoi(req.PageToken)
		if parseErr != nil {
			return nil, &InvalidPageTokenError{Token: req.PageToken}
		}
		startIdx = offset
	}

	if startIdx > len(stripped) {
		startIdx = len(stripped)
	}

	remaining := stripped[startIdx:]

	// Apply page size.
	pageSize := int(req.PageSize)
	if pageSize <= 0 {
		pageSize = len(remaining)
	}

	var page []string
	var nextPageToken string
	if pageSize >= len(remaining) {
		page = remaining
	} else {
		page = remaining[:pageSize]
		nextPageToken = strconv.Itoa(startIdx + pageSize)
	}

	return &ListEntitiesResponse{
		Keys:          page,
		NextPageToken: nextPageToken,
		TotalCount:    totalCount,
	}, nil
}

// validateEntityWrite checks that the entity type, ID, and data are all
// non-empty. Returns a typed error if any validation fails.
func validateEntityWrite(entityType EntityType, id string, data []byte) error {
	if entityType == "" {
		return &EntityEmptyTypeError{}
	}
	if id == "" {
		return &EntityEmptyIDError{EntityType: entityType}
	}
	if len(data) == 0 {
		return &EntityEmptyDataError{EntityType: entityType, ID: id}
	}
	return nil
}

// ---------------------------------------------------------------------------
// Error translation
// ---------------------------------------------------------------------------

// translateReadError converts QuicRaft read errors to service-level typed
// errors. KeyNotFoundError and NotLeaderError are mapped to their service
// equivalents.
func (s *KVService) translateReadError(err error) error {
	var knf *kv.KeyNotFoundError
	if errors.As(err, &knf) {
		return &KeyNotFoundError{Key: knf.Key}
	}

	var nle *quicraft.NotLeaderError
	if errors.As(err, &nle) {
		return &NotLeaderError{
			ShardID:       nle.ShardID,
			LeaderID:      nle.LeaderID,
			LeaderAddress: nle.LeaderAddress,
		}
	}

	return &ReadError{Err: err}
}

// keyIsAbsent reports whether a point-lookup result handed back by the Raft
// host means "no such key".
//
// The first arm is the state machines' documented answer: Lookup returns an
// untyped nil for a key it does not hold, and FastStateMachine.lookupKey
// documents the trap of returning a typed one.
//
// The second arm COMPENSATES FOR AN UPSTREAM DEFECT and is not a defensive
// nil check — do not simplify it away. go-quicraft's rsm.StateMachine.Lookup
// has a fast path for []byte queries that forwards to sm.NALookup and returns
// its result directly, which boxes a []byte(nil) into a NON-NIL interface{}.
// The state machines that implement sm.NALookup are DiskAdapter and
// HighPerfAdapter, so on raft.sm_type disk and highperf a missing key arrived
// here as a non-nil interface holding a nil slice and was reported as a
// successful read of an empty value: Exists answered true for every key ever
// asked about, including keys never written and keys just deleted (measured
// 2026-09-02, sm_type disk / sm_storage file, single-replica raft). The
// sm_types with no NALookup went down the generic path and were correct,
// which is why only some cells misbehaved.
//
// Distinguishing the two on nil-ness is EXACT rather than approximate: every
// storage engine behind these adapters returns (nil, nil) for an absent key
// and a defensively copied make([]byte, len(v)) for a present one, which is
// non-nil even at length zero. A genuinely empty value therefore still reads
// back as an empty value, not as not-found.
//
// This is the smallest correct change go-qrdb can make on its own and it is
// bounded to the four call sites that pass a bare []byte key as the query —
// the only queries the upstream fast path fires on. It does NOT fix any other
// consumer of Host.SyncRead. The real fix belongs upstream and is filed as
// go-quicraft#73; when it lands and this repo pins the release that carries
// it, this second arm can be deleted.
func keyIsAbsent(result interface{}) bool {
	if result == nil {
		return true
	}
	data, ok := result.([]byte)
	return ok && data == nil
}

// unexpectedResultTypeError is returned when SyncRead returns a result
// that does not match the expected type.
type unexpectedResultTypeError struct{}

// Error returns a human-readable description.
func (e *unexpectedResultTypeError) Error() string {
	return "unexpected result type from state machine"
}

// AdminServiceOption configures optional AdminService behavior.
type AdminServiceOption func(*AdminService)

// WithStateMachineFactory sets the state machine factory used by StartShard
// to create state machines for new shards.
func WithStateMachineFactory(factory sm.CreateFunc) AdminServiceOption {
	return func(s *AdminService) {
		s.smFactory = factory
	}
}

// WithDefaultShardConfig sets the base Raft configuration used when starting
// new shards. ShardID and ReplicaID are overridden per request from the
// StartShardRequest fields.
// WithCapabilityProfile pins this AdminService instance to an explicit
// effective capability profile (build tags x run mode x config) instead of
// the process-global sealed profile. Composition roots that can host more
// than one node per process (the SDK) use this so each node reports its
// own truth.
func WithCapabilityProfile(profile capabilities.Capabilities) AdminServiceOption {
	return func(s *AdminService) { s.profile = &profile }
}

func WithDefaultShardConfig(cfg config.Config) AdminServiceOption {
	return func(s *AdminService) {
		s.defaultCfg = cfg
	}
}

// AdminService implements AdminServicer backed by a QuicRaft host.
type AdminService struct {
	host       AdminHost
	smFactory  sm.CreateFunc
	defaultCfg config.Config
	profile    *capabilities.Capabilities
	// nodeCompaction is the shared store's compaction table, which holds
	// the platform's node-keyspace policy (WithNodeCompaction).
	nodeCompaction CompactionStateStore

	// joinToken is AdminService's member-side CSR join-token minting
	// configuration (see admin_join_token.go, ClusterJoinTokenMinter). It
	// is its own mutex-guarded value, not plain fields on AdminService,
	// because it is set late (SetClusterJoinTokenStore, after the
	// replicated KV store exists) and must be safe to read concurrently
	// with that bind.
	joinToken clusterJoinTokenState

	// memberLedger is the join ledger member add reads and completes
	// (BindMemberLedger); nil until the node has bound one.
	memberLedger atomic.Pointer[clusterenroll.MemberLedger]

	// systemVotes are the adds of a voter of the system shard under way
	// (beginSystemVote).
	systemVotes systemVotes

	// systemNode decides and records who says that a node is the system
	// tenant's (BindSystemNodeControls); nil until the server has bound it,
	// and then every such act is refused.
	systemNode atomic.Pointer[systemNodeControls]

	// leaderTransferTimeout bounds TransferLeadership's wait for the named
	// replica to take over; zero means defaultLeaderTransferWaitTimeout.
	leaderTransferTimeout time.Duration

	// tenantReplicaHosts lists the started isolated-tenant hosts whose
	// replicas StateHashes reports beside this host's (see
	// SetTenantReplicaHosts). It is bound late, after the server's tenant
	// host registry exists, so it is read atomically.
	tenantReplicaHosts atomic.Pointer[tenantReplicaHostsBox]

	// leaderWaitTimeout and leaderWaitInterval bound awaitShardLeader, the
	// wait every membership change makes for a known leader before it
	// proposes.
	leaderWaitTimeout  time.Duration
	leaderWaitInterval time.Duration

	// joinAttestation, when set, admits a replica to a group only with a
	// fresh attestation (WithJoinAttestation, AddMemberAttested).
	joinAttestation *cluster.JoinAttestationGate

	// resultOf, when set (tests only), substitutes the result an add waits
	// on for its request state (membershipResultOf); nil waits on it.
	resultOf func(*quicraft.RequestState) membershipResult
}

// NewAdminService creates a new AdminServicer backed by the given host.
// Optional AdminServiceOption values configure state machine factories
// and other behavior.
func NewAdminService(host AdminHost, opts ...AdminServiceOption) AdminServicer {
	svc := &AdminService{
		host:               host,
		leaderWaitTimeout:  defaultScaleLeaderWaitTimeout,
		leaderWaitInterval: defaultScaleLeaderWaitInterval,
	}
	for _, opt := range opts {
		opt(svc)
	}
	return svc
}

// Health returns the current health status of the host. The Status field
// maps directly from the QuicRaft HealthCheck. The Leader field is derived
// from shard information.
func (s *AdminService) Health(_ context.Context) (*HealthStatus, error) {
	hs := s.host.HealthCheck()

	isLeader := false
	for _, si := range hs.Shards {
		if si.IsLeader {
			isLeader = true
			break
		}
	}

	return &HealthStatus{
		Status:             hs.Status,
		Leader:             isLeader,
		DiagnosticsDropped: hs.DiagnosticsDropped,
	}, nil
}

// Status returns detailed status information about the host and all loaded
// shards. This includes the host identity, Raft address, leadership state,
// drain state, and per-shard information.
func (s *AdminService) Status(_ context.Context) (*StatusInfo, error) {
	info := s.host.NodeHostInfo(quicraft.NodeHostInfoOption{SkipLogInfo: true})

	// LeaderID names the leader of the primary shard (the lowest ShardID),
	// as this node sees it, so every member of a healthy cluster reports
	// the same LeaderID; a follower no longer reports 0.
	isLeader := false
	var leaderID, primary uint64
	for i, si := range info.ShardInfoList {
		isLeader = isLeader || si.IsLeader
		if i == 0 || si.ShardID < primary {
			primary = si.ShardID
			leaderID = si.LeaderID
		}
	}

	return &StatusInfo{
		NodeID:      s.host.ID(),
		RaftAddress: info.RaftAddress,
		IsLeader:    isLeader,
		LeaderID:    leaderID,
		ShardCount:  s.host.ShardCount(),
		IsDraining:  s.host.IsDraining(),
		Shards:      info.ShardInfoList,
	}, nil
}

// Peers returns the peer membership for all loaded shards. Each shard's
// membership includes all known replicas, their addresses, and which
// replica is the current leader.
func (s *AdminService) Peers(_ context.Context) (*PeersInfo, error) {
	if err := refuseStandalone(s.host, "Peers"); err != nil {
		return nil, err
	}
	info := s.host.NodeHostInfo(quicraft.NodeHostInfoOption{SkipLogInfo: true})

	shards := make([]ShardPeers, 0, len(info.ShardInfoList))
	for _, si := range info.ShardInfoList {
		peers := make([]PeerInfo, 0, len(si.Nodes))
		for replicaID, addr := range si.Nodes {
			peers = append(peers, PeerInfo{
				ReplicaID: replicaID,
				Address:   addr,
				IsLeader:  replicaID == si.LeaderID,
			})
		}
		shards = append(shards, ShardPeers{
			ShardID:  si.ShardID,
			LeaderID: si.LeaderID,
			Peers:    peers,
		})
	}

	return &PeersInfo{Shards: shards}, nil
}

// AddMember adds a new replica to the specified shard. The request is
// proposed through Raft and completes when the membership change is
// committed.
//
// The identity committed with the replica is identity when given, otherwise
// the one go-quicraft already committed for the replica or its host, otherwise
// the one the join ledger records for the node (see ResolveMemberIdentity and
// BindMemberLedger). The replica is admitted only on a node that
// advertises every feature this group uses (admitReplica) -- it is caught up
// by replaying the group's log, so a node whose binary cannot apply
// something already active in the log must never be added to it.
func (s *AdminService) AddMember(ctx context.Context, shardID, replicaID uint64, raftAddr, identity string) error {
	if s.joinAttestation != nil {
		return s.joinAttestation.Admit(ctx, shardID, replicaID, raftAddr, identity, nil)
	}
	return s.addMember(ctx, shardID, replicaID, raftAddr, identity)
}

// addMember is AddMember past the join-attestation gate.
func (s *AdminService) addMember(ctx context.Context, shardID, replicaID uint64, raftAddr, identity string) error {
	// binding is the system-shard membership release admission compared
	// against: the add is proposed only on that configuration, so two
	// concurrent adds of non-adjacent releases cannot both land. Its change
	// ID is the add's configChangeIndex, which go-quicraft refuses with
	// ErrStaleConfigChange when another membership change committed in
	// between; it skips that check for 0, so a binding to the initial
	// configuration is compared before the proposal. The recheck and the
	// request through its result run under the gate's per-node lock
	// (requestAddBound), so a concurrent add through this node cannot
	// commit between them. An add whose wait times out after it may have
	// reached raft returns its error at once but keeps that lock until its
	// outcome is delivered, so a later add cannot recheck against the
	// membership before it.
	// It is not Required for any other shard: release admission is about
	// system-shard membership, and another shard's configuration change
	// index is a different counter.
	if err := s.awaitAddLeader(ctx, "add", shardID); err != nil {
		return err
	}
	binding, err := admitReplica(s.host, shardID, raftAddr)
	if err != nil {
		return err
	}
	resolved, err := resolveMemberIdentity(ctx, s.host, s.memberLedger.Load(), shardID, replicaID, raftAddr, identity)
	if err != nil {
		return err
	}
	err = s.requestAddBound(ctx, shardID, replicaID, raftAddr, resolved, binding, s.requestAdd)
	if !binding.Required || !staleConfiguration(err) {
		return s.recordAdded(ctx, shardID, replicaID, raftAddr, resolved, err)
	}
	// The membership changed after admission: admit once more against the
	// new configuration (a refusal now is the release gap) and retry once.
	if binding, err = admitReplica(s.host, shardID, raftAddr); err != nil {
		return err
	}
	err = s.requestAddBound(ctx, shardID, replicaID, raftAddr, resolved, binding, s.requestAdd)
	return s.recordAdded(ctx, shardID, replicaID, raftAddr, resolved, err)
}

// requestAddBound proposes an add through request bound to binding. A
// Required binding is rechecked (change ID 0 too, which go-quicraft does not
// compare) and the request runs through its result under the gate's per-node
// lock (featuregate.Gate.ProposeBound), so no other bound add through this
// node commits between the recheck and this add's append. A request whose
// outcome is unknown (any maybe-applied failure after it may have reached
// raft) returns its error at once,
// but the lock stays held until the add's outcome is definitive (pending), or
// until the gate closes (stop), which also stops resolving it. ctx is the
// handler's: an add waiting for that lock gives up with ctx.Err() when ctx
// ends, and proposes nothing.
func (s *AdminService) requestAddBound(ctx context.Context, shardID, replicaID uint64, raftAddr, identity string, binding featuregate.ConfigBinding,
	request func(context.Context, <-chan struct{}, uint64, uint64, string, string, uint64) (<-chan struct{}, error)) error {
	return proposeBound(ctx, s.host, shardID, binding, func(stop <-chan struct{}) (<-chan struct{}, error) {
		return request(ctx, stop, shardID, replicaID, raftAddr, identity, binding.ConfigChangeID)
	})
}

// membershipResult is the part of a *quicraft.RequestState a membership
// change waits on.
type membershipResult interface {
	Result() (quicraft.RequestResult, error)
	ResultC() <-chan quicraft.RequestResult
}

// membershipResultOf is the result an add waits on for rs: rs itself unless
// a test substituted resultOf.
func (s *AdminService) membershipResultOf(rs *quicraft.RequestState) membershipResult {
	if s.resultOf != nil {
		return s.resultOf(rs)
	}
	return rs
}

// awaitAdd waits for an add's result. When the add's outcome is unknown (any
// *quicraft.MaybeAppliedError: a timeout, or a persistence, apply or shard
// failure after the proposal may have reached raft; go-quicraft does not
// cancel it, so it can still commit), it returns the error with a pending channel that is closed once
// resolveAdd ends the resolution from the shard's committed
// membership, or once stop closes (the gate that fences the add closed). A
// stop that is already closed (an unfenced add) returns the error with a nil
// pending and resolves nothing. Any other outcome is final and returns a nil
// pending.
func (s *AdminService) awaitAdd(rs membershipResult, a pendingAdd, stop <-chan struct{}) (pending <-chan struct{}, err error) {
	_, err = rs.Result()
	if err == nil {
		return nil, nil
	}
	if !ambiguousAdd(err) {
		return nil, err
	}
	if stopped(stop) {
		// The add may still commit, so it is never reported as settled
		// (a nil pending would let the gate withdraw the release intent
		// that fences it): an already-closed pending keeps the fence.
		closed := make(chan struct{})
		close(closed)
		return closed, err
	}
	// go-quicraft completes a RequestState once (ResultC "receives exactly
	// one value"), and the timed-out wait may itself have been that value
	// (the pending-proposal sweeper's ambiguous completion), so nothing
	// waits on it again: the add is resolved from the shard's committed
	// membership while the fence stays held.
	resolved := make(chan struct{})
	go func() {
		defer close(resolved)
		s.resolveAdd(a, stop)
	}()
	return resolved, err
}

// stopped reports whether stop is closed.
func stopped(stop <-chan struct{}) bool {
	select {
	case <-stop:
		return true
	default:
		return false
	}
}

// stopContext returns a context that ends after timeout or once stop closes.
func stopContext(stop <-chan struct{}, timeout time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	go func() {
		select {
		case <-stop:
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, cancel
}

// ambiguousAdd reports whether err leaves an add's outcome unknown: any
// go-quicraft *MaybeAppliedError (a timeout, or a persistence, apply or shard
// failure after the proposal was delivered) means the entry may still commit,
// so the add stays unresolved and fenced until resolveAdd settles it.
func ambiguousAdd(err error) bool {
	return errors.As(err, new(*quicraft.MaybeAppliedError))
}

// pendingAdd is an add whose outcome is unknown, with the way to propose it
// again bound to the same configuration change ID.
type pendingAdd struct {
	shardID, replicaID, configChangeID uint64
	repropose                          func(context.Context) (*quicraft.RequestState, error)
}

// ambiguousAddAttemptTimeout bounds each membership read and re-proposal of
// an ambiguous add's resolution; ambiguousAddRetryInterval paces them.
const (
	ambiguousAddAttemptTimeout = 5 * time.Second
	ambiguousAddRetryInterval  = 250 * time.Millisecond
)

// resolveAdd returns once the resolution of the ambiguous add a ends: the
// replica is in the committed membership (the add, or a later re-proposal of
// it, committed), the shard's configuration change ID is not the bound one
// (a re-proposal under the same binding would be refused, so there is nothing
// more to propose; this does not prove the original add can no longer
// commit, since the binding is checked only at enqueue), or the host is
// closed. It also returns once stop closes (the gate fencing the add
// closed), which cancels the attempt in flight. When it returns, pending
// closes and the gate's lock is freed. While none is seen it proposes the add
// again under the same binding, which forces an outcome: success commits it,
// ErrStaleConfigChange means the membership moved (the next read ends the
// resolution), a refused join attestation ends it (an attested join's
// admission has expired or its leadership changed, and no re-proposal of it
// can ever be made again: see checkJoinAdmission), and so does a refused vote
// in the system shard (checkSystemVote), and anything else -- a
// change still pending, no leader, another ambiguous wait -- is retried.
func (s *AdminService) resolveAdd(a pendingAdd, stop <-chan struct{}) {
	for {
		if stopped(stop) || s.addSettled(a, stop) || stopped(stop) {
			return
		}
		ctx, cancel := stopContext(stop, ambiguousAddAttemptTimeout)
		rs, err := a.repropose(ctx)
		if err == nil {
			_, err = s.membershipResultOf(rs).Result()
		}
		cancel()
		switch {
		case err == nil, errors.Is(err, quicraft.ErrClosed), errors.As(err, new(*cluster.JoinAttestationError)),
			errors.As(err, new(*NotSystemNodeError)):
			return
		case errors.Is(err, quicraft.ErrStaleConfigChange):
			continue
		}
		timer := time.NewTimer(ambiguousAddRetryInterval)
		select {
		case <-stop:
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

// addSettled reads the shard's membership linearizably and reports whether
// the resolution of the ambiguous add a ends (see resolveAdd). A closed host
// ends it: nothing more can be proposed through it. A closed stop cancels the read.
func (s *AdminService) addSettled(a pendingAdd, stop <-chan struct{}) bool {
	ctx, cancel := stopContext(stop, ambiguousAddAttemptTimeout)
	defer cancel()
	m, err := s.host.SyncGetShardMembership(ctx, a.shardID)
	if err != nil || m == nil {
		return errors.Is(err, quicraft.ErrClosed)
	}
	if _, ok := m.Nodes[a.replicaID]; ok {
		return true
	}
	if _, ok := m.Observers[a.replicaID]; ok {
		return true
	}
	return m.ConfigChangeID != a.configChangeID
}

// requestAdd proposes adding replicaID with its identity, ordered after the
// configuration change configChangeID (0 skips the ordering check), and
// waits for the result; pending is non-nil when that wait ended with the
// outcome unknown (awaitAdd).
func (s *AdminService) requestAdd(ctx context.Context, stop <-chan struct{}, shardID, replicaID uint64, raftAddr, identity string, configChangeID uint64) (<-chan struct{}, error) {
	admitted := ctx
	// proposeBound proposes the add; release frees the context the proposal
	// runs under once its result has arrived. An attested join's admission,
	// its deadline and its leadership, bounds every proposal of it, a
	// re-proposal included; an add that is not an attested admission runs
	// on ctx itself and registers nothing.
	proposeBound := func(ctx context.Context) (rs *quicraft.RequestState, release context.CancelFunc, err error) {
		if err := s.checkJoinAdmission(admitted, shardID, replicaID); err != nil {
			return nil, nil, err
		}
		if err := s.checkSystemVote(ctx, shardID, replicaID, raftAddr, identity); err != nil {
			return nil, nil, err
		}
		pctx, cancel := joinProposalContext(admitted, ctx)
		rs, err = s.host.RequestAddNodeWithIdentity(pctx, shardID, replicaID, raftAddr, identity, configChangeID)
		if err != nil {
			cancel()
			return nil, nil, err
		}
		return rs, cancel, nil
	}
	// A re-proposal (resolveAdd) runs under a context resolveAdd cancels as
	// soon as that proposal's result arrives; the bound context derived from
	// it ends with it, so nothing outlives the result.
	repropose := func(ctx context.Context) (*quicraft.RequestState, error) {
		rs, _, err := proposeBound(ctx)
		return rs, err
	}
	voteSettled := s.beginSystemVote(shardID, replicaID)
	rs, release, err := proposeBound(ctx)
	if err != nil {
		voteSettled()
		return nil, s.translateMembershipError("add", err)
	}
	// awaitAdd waits for this proposal's result before it returns (an
	// ambiguous outcome is resolved by re-proposals), so the proposal's
	// context is released here.
	pending, err := s.awaitAdd(s.membershipResultOf(rs), pendingAdd{
		shardID: shardID, replicaID: replicaID, configChangeID: configChangeID, repropose: repropose,
	}, stop)
	release()
	if pending == nil {
		voteSettled()
	} else {
		go func() {
			<-pending
			voteSettled()
		}()
	}
	if err != nil {
		return pending, s.translateMembershipError("add", err)
	}
	return nil, nil
}

// AddObserverMember adds a new replica to the specified shard as a
// non-voting observer rather than a voter. It is a distinct interface
// method (ObserverMemberAdder), not an AddMember parameter, for the same
// reason ClusterJoinTokenMinter and MemberPromoter are distinct interfaces
// -- see admin_join_token.go. An observer added this way is promoted to a
// voter later with PromoteMember; it is caught up by replaying the group's
// log exactly as a voter is, so the same feature-advertisement admission
// check (admitReplica) applies. The addition is bound to the system-shard
// configuration admission checked, exactly as AddMember's: a membership
// change committed in between makes go-quicraft refuse it with
// ErrStaleConfigChange, and it is admitted once more against the new
// configuration and retried once, so an observer and a concurrent voter
// of non-adjacent releases cannot both land.
// With a join-attestation gate set
// (WithJoinAttestation) an observer joins the group's log as a voter does,
// so it is refused as AddMember is: the call carries no attestation.
func (s *AdminService) AddObserverMember(ctx context.Context, shardID, replicaID uint64, raftAddr, identity string) error {
	if s.joinAttestation != nil {
		return s.joinAttestation.Admit(ctx, shardID, replicaID, raftAddr, identity, nil)
	}
	if err := s.awaitAddLeader(ctx, "add-observer", shardID); err != nil {
		return err
	}
	binding, err := admitReplica(s.host, shardID, raftAddr)
	if err != nil {
		return err
	}
	resolved, err := resolveMemberIdentity(ctx, s.host, s.memberLedger.Load(), shardID, replicaID, raftAddr, identity)
	if err != nil {
		return err
	}
	err = s.requestAddBound(ctx, shardID, replicaID, raftAddr, resolved, binding, s.requestAddObserver)
	if !binding.Required || !staleConfiguration(err) {
		return s.recordAdded(ctx, shardID, replicaID, raftAddr, resolved, err)
	}
	// The membership changed after admission: admit once more against the
	// new configuration (a refusal now is the release gap) and retry once.
	if binding, err = admitReplica(s.host, shardID, raftAddr); err != nil {
		return err
	}
	err = s.requestAddBound(ctx, shardID, replicaID, raftAddr, resolved, binding, s.requestAddObserver)
	return s.recordAdded(ctx, shardID, replicaID, raftAddr, resolved, err)
}

// requestAddObserver proposes the observer addition bound to configChangeID
// and waits for its result, as requestAdd does for a voter (an ambiguous
// timeout returns a pending channel the same way).
func (s *AdminService) requestAddObserver(ctx context.Context, stop <-chan struct{}, shardID, replicaID uint64, raftAddr, identity string, configChangeID uint64) (<-chan struct{}, error) {
	propose := func(ctx context.Context) (*quicraft.RequestState, error) {
		return s.host.RequestAddObserverWithIdentity(ctx, shardID, replicaID, raftAddr, identity, configChangeID)
	}
	rs, err := propose(ctx)
	if err != nil {
		return nil, s.translateMembershipError("add-observer", err)
	}
	pending, err := s.awaitAdd(s.membershipResultOf(rs), pendingAdd{
		shardID: shardID, replicaID: replicaID, configChangeID: configChangeID, repropose: propose,
	}, stop)
	if err != nil {
		return pending, s.translateMembershipError("add-observer", err)
	}
	return nil, nil
}

// RemoveMember removes a replica from the specified shard. The request is
// proposed through Raft and completes when the membership change is
// committed.
func (s *AdminService) RemoveMember(ctx context.Context, shardID, replicaID uint64) error {
	if err := s.awaitShardLeader(ctx, "remove", shardID); err != nil {
		return err
	}
	rs, err := s.host.RequestRemoveNode(ctx, shardID, replicaID, 0)
	if err != nil {
		return s.translateMembershipError("remove", err)
	}

	if _, err := rs.Result(); err != nil {
		return s.translateMembershipError("remove", err)
	}

	return nil
}

// PromoteMember promotes replicaID from a committed observer of shardID to
// a voter. It reads the shard's committed membership, refuses with
// *MemberNotObserverError when replicaID is not an observer there, and
// proposes an AddNode carrying the observer's own committed address and
// identity -- go-quicraft applies that as a role change in place, without
// restarting the replica.
//
// With a join-attestation gate set (WithJoinAttestation) promotion is
// refused with *cluster.JoinAttestationError (reason missing): a voter is
// admitted only with a fresh attestation, and an observer may predate the
// gate or come from a path the gate does not see, so PromoteMemberAttested
// is the only promotion then.
func (s *AdminService) PromoteMember(ctx context.Context, shardID, replicaID uint64) error {
	if s.joinAttestation != nil {
		return s.joinAttestation.Admit(ctx, shardID, replicaID, "", "", nil)
	}
	return s.promoteMember(ctx, shardID, replicaID, nil)
}

// promoteMember promotes replicaID to a voter of shardID. When att is
// non-nil the gate must first admit it for the observer's own committed
// identity and Raft address, so an attestation made for another node, or
// for another address, promotes nothing.
func (s *AdminService) promoteMember(ctx context.Context, shardID, replicaID uint64, att *cluster.JoinAttestation) error {
	if err := s.awaitShardLeader(ctx, "promote", shardID); err != nil {
		return err
	}
	m, err := s.host.SyncGetShardMembership(ctx, shardID)
	if err != nil {
		return s.translateMembershipError("promote", err)
	}
	if m == nil {
		return &MemberNotObserverError{ShardID: shardID, ReplicaID: replicaID}
	}
	addr, ok := m.Observers[replicaID]
	if !ok {
		return &MemberNotObserverError{ShardID: shardID, ReplicaID: replicaID}
	}
	identity := m.Identities[replicaID]
	if att != nil {
		if ctx, err = s.admitJoin(ctx, shardID, replicaID, addr, identity, att); err != nil {
			return err
		}
		if err := s.checkJoinAdmission(ctx, shardID, replicaID); err != nil {
			return err
		}
	}

	if err := s.checkSystemVote(ctx, shardID, replicaID, addr, identity); err != nil {
		return err
	}

	// An attested promotion is proposed under its admission's deadline, so
	// it cannot outlive the evidence that admitted it.
	ctx, cancel := joinProposalContext(ctx, ctx)
	defer cancel()
	rs, err := s.host.RequestAddNodeWithIdentity(ctx, shardID, replicaID, addr, identity, 0)
	if err != nil {
		return s.translateMembershipError("promote", err)
	}

	if _, err := rs.Result(); err != nil {
		return s.translateMembershipError("promote", err)
	}

	return nil
}

// translateMembershipError converts QuicRaft membership-change errors to
// service-level typed errors. NotLeaderError is mapped to service.NotLeaderError
// so callers (in particular the REST/gRPC leader-forwarding paths) can
// redirect the request to the current leader instead of surfacing a generic
// failure. All other errors, a maybe-applied change among them, are wrapped
// as MembershipError.
func (s *AdminService) translateMembershipError(op string, err error) error {
	if nle, ok := notLeaderRefusal(err); ok {
		return nle
	}
	var notSystem *NotSystemNodeError
	if errors.As(err, &notSystem) {
		return notSystem
	}
	return &MembershipError{Op: op, Err: err}
}

// awaitShardLeader holds a membership change until this node knows a leader
// for shardID, bounded by leaderWaitTimeout (*ShardLeaderTimeoutError, a 503,
// when it does not). go-quicraft refuses a membership change with "not
// leader for shard N, leader unknown" while an election is in progress, and
// a refusal that names no leader is one no transport can forward. Once a
// leader is known the change proposes as before: here when this node leads,
// otherwise refused with a *NotLeaderError naming the leader, which the
// transports forward.
//
// It waits; it never retries the proposal. A membership change that timed
// out may still have committed, so proposing it again could report a
// promote as "not a committed observer" or an add as a duplicate.
//
// A lookup error -- the shard is not hosted here, or the host is closed --
// does not clear by waiting, so it ends the change at once, as it did
// before the wait existed.
func (s *AdminService) awaitShardLeader(ctx context.Context, op string, shardID uint64) error {
	resolver := hostLeaderResolver{host: s.host}
	if _, _, err := resolver.LeaderReplicaID(ctx, shardID); err != nil {
		return s.translateMembershipError(op, err)
	}
	return waitForShardLeaderKnown(ctx, resolver, shardID, s.leaderWaitTimeout, s.leaderWaitInterval)
}

// awaitAddLeader is awaitShardLeader for a change that adds a replica, and
// refuses it with a *NotLeaderError naming the leader when that is another
// node's replica of shardID. An add is admitted, resolves an identity and
// claims its release in the store before go-quicraft sees it, on timers that
// are not the request's. go-quicraft answers a request whose context has
// ended with a timeout and does not name its leader, so an add a follower was
// slow to prepare was never forwarded. The leader admits the add it is
// forwarded, so nothing is left unchecked here.
//
// A leader this node has no address for could not be forwarded to: the add
// goes on, and go-quicraft refuses it.
func (s *AdminService) awaitAddLeader(ctx context.Context, op string, shardID uint64) error {
	if err := s.awaitShardLeader(ctx, op, shardID); err != nil {
		return err
	}
	leaderID, known, err := s.host.LeaderID(shardID)
	if err != nil {
		return s.translateMembershipError(op, err)
	}
	if !known {
		return nil
	}
	info := s.host.NodeHostInfo(quicraft.NodeHostInfoOption{SkipLogInfo: true})
	if info == nil {
		return nil
	}
	for _, si := range info.ShardInfoList {
		if si.ShardID != shardID || si.ReplicaID == leaderID {
			continue
		}
		if addr := si.Nodes[leaderID]; addr != "" {
			return &NotLeaderError{ShardID: shardID, LeaderID: leaderID, LeaderAddress: addr}
		}
	}
	return nil
}

// hostLeaderResolver adapts a Host to shardLeaderResolver, so AdminService
// waits out an election through the same waitForShardLeaderKnown the
// scale and rebalance paths use.
type hostLeaderResolver struct {
	host Host
}

// LeaderReplicaID reports the replica this node believes leads shardID.
func (r hostLeaderResolver) LeaderReplicaID(_ context.Context, shardID uint64) (uint64, bool, error) {
	return r.host.LeaderID(shardID)
}

// RequestSnapshot triggers an asynchronous snapshot for the specified shard.
// The request completes when the snapshot is initiated, not when it finishes.
func (s *AdminService) RequestSnapshot(ctx context.Context, shardID uint64) error {
	rs, err := s.host.RequestSnapshot(ctx, shardID)
	if err != nil {
		return &SnapshotRequestError{Err: err}
	}

	if _, err := rs.Result(); err != nil {
		return &SnapshotRequestError{Err: err}
	}

	return nil
}

// Drain transitions the host into drain mode where new proposals and reads
// are rejected while in-flight operations complete. This is used for
// graceful shutdown.
func (s *AdminService) Drain(_ context.Context) error {
	if err := refuseStandalone(s.host, "Drain"); err != nil {
		return err
	}
	if err := s.host.Drain(); err != nil {
		return &DrainError{Err: err}
	}
	return nil
}

// Capabilities returns the effective feature set of this node: the
// per-instance profile when one was pinned (WithCapabilityProfile), else
// the process-global view from the capabilities package (the sealed
// profile after a composition root seals, or the compile-time fallback).
func (s *AdminService) Capabilities(_ context.Context) (*capabilities.Capabilities, error) {
	var caps capabilities.Capabilities
	if s.profile != nil {
		caps = *s.profile
		// A per-node profile reports the build's wire version, as Seal
		// stamps it on the process-wide one: no composition root can
		// report another value.
		caps.WireVersion = capabilities.WireVersion
	} else {
		caps = capabilities.Get()
	}
	caps.ActiveFeatures = s.activeFeatures()
	return &caps, nil
}

// activeFeatures lists the gated features this service's host uses, as
// every gated write checks them: a FeatureGatedHost answers per feature
// (activation is cluster-wide, so the data shard stands for every shard); a host
// that gates nothing uses every feature of its build.
func (s *AdminService) activeFeatures() []string {
	gated, ok := s.host.(FeatureGatedHost)
	if !ok {
		return featuregate.ActiveNames(nil)
	}
	return featuregate.ActiveNames(func(f feature.Feature) bool {
		return gated.FeatureEnabled(shard.ShardKV, f)
	})
}

// StartShard initializes and starts a Raft group for the given shard.
// A state machine factory must be registered via WithStateMachineFactory
// before calling this method.
func (s *AdminService) StartShard(ctx context.Context, req *StartShardRequest) error {
	// The user range is the cluster's to issue, to databases; a group started
	// there by hand could hold an ID the claimer gives a database.
	if req.ShardID >= shard.UserMin {
		return &UserRangeShardError{ShardID: req.ShardID}
	}
	// With a join-attestation gate set, a bootstrap that names other
	// members starts a voting group whose voters no gate admitted: refuse
	// it, as addObserverReplica refuses an unattested replica, before any
	// identity lookup or start. A one-member bootstrap admits no one, and a
	// join start runs a replica the leader admitted through the gate.
	if s.joinAttestation != nil && !req.Join && len(req.Members) > 1 {
		return s.joinAttestation.Admit(ctx, req.ShardID, req.ReplicaID, req.Members[req.ReplicaID], "", nil)
	}
	if err := refuseStandalone(s.host, "StartShard"); err != nil {
		return err
	}
	if s.smFactory == nil {
		return &NoStateMachineFactoryError{}
	}
	cfg := s.defaultCfg
	cfg.ShardID = req.ShardID
	cfg.ReplicaID = req.ReplicaID
	identities, err := MemberIdentities(ctx, s.host, req.ShardID, req.ReplicaID, req.Join, req.Members)
	if err != nil {
		return err
	}
	cfg.MemberIdentities = identities

	if err := s.host.StartShard(req.Members, req.Join, s.smFactory, cfg); err != nil {
		return &ShardStartError{ShardID: req.ShardID, Err: err}
	}
	return nil
}

// StopShard stops the Raft group for the given shard.
func (s *AdminService) StopShard(_ context.Context, shardID uint64) error {
	if err := refuseStandalone(s.host, "StopShard"); err != nil {
		return err
	}
	if err := s.host.StopShard(shardID); err != nil {
		return &ShardStopError{ShardID: shardID, Err: err}
	}
	return nil
}

// GetShardState returns the Raft state for a shard including the
// configuration change index, term, and current leader.
func (s *AdminService) GetShardState(_ context.Context, shardID uint64) (*ShardStateResponse, error) {
	if err := refuseStandalone(s.host, "GetShardState"); err != nil {
		return nil, err
	}
	configChangeIndex, term, err := s.host.GetShardRaftState(shardID)
	if err != nil {
		return nil, &ShardStateError{ShardID: shardID, Err: err}
	}
	leaderID, hasLeader, err := s.host.LeaderID(shardID)
	if err != nil {
		return nil, &ShardStateError{ShardID: shardID, Err: err}
	}
	return &ShardStateResponse{
		ShardID:           shardID,
		ConfigChangeIndex: configChangeIndex,
		Term:              term,
		LeaderID:          leaderID,
		HasLeader:         hasLeader,
	}, nil
}

// GetTopology returns the full cluster topology as seen from this node,
// including all loaded shards and their membership.
func (s *AdminService) GetTopology(_ context.Context) (*TopologyResponse, error) {
	if err := refuseStandalone(s.host, "GetTopology"); err != nil {
		return nil, err
	}
	info := s.host.NodeHostInfo(quicraft.NodeHostInfoOption{SkipLogInfo: true})
	shards := make([]TopologyShardInfo, 0, len(info.ShardInfoList))
	for _, si := range info.ShardInfoList {
		shards = append(shards, TopologyShardInfo{
			ShardID:   si.ShardID,
			ReplicaID: si.ReplicaID,
			IsLeader:  si.IsLeader,
			LeaderID:  si.LeaderID,
			Nodes:     si.Nodes,
		})
	}
	return &TopologyResponse{
		NodeID:      s.host.ID(),
		RaftAddress: s.host.RaftAddress(),
		ShardCount:  s.host.ShardCount(),
		Shards:      shards,
	}, nil
}

// The internal-key predicate and the two filters built on it live in
// internal_keys.go, which is the canonical declaration of the reserved
// namespace for every layer.
