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

package service

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	quicraftproto "github.com/jeremyhahn/go-quicraft/pkg/proto"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/vector"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// MVCCKVServicer extends KVServicer with MVCC-aware operations that expose
// revision metadata, historical reads, and range queries. Implementations
// operate on a versioned key-value store where every mutation creates a
// new revision.
type MVCCKVServicer interface {
	KVServicer

	// PutWithLease stores a key-value pair with an attached lease.
	// When the lease expires, the key is automatically deleted.
	// Returns the resulting key-value with revision metadata.
	PutWithLease(ctx context.Context, key string, value []byte, leaseID int64) (*KeyValue, error)

	// PutWithLeaseAndMode stores a key-value pair with an attached lease
	// and the specified write durability. Returns the resulting key-value
	// with revision metadata.
	PutWithLeaseAndMode(ctx context.Context, key string, value []byte, leaseID int64, mode writemode.Mode) (*KeyValue, error)

	// GetRevision retrieves a key-value pair with full MVCC revision
	// metadata at the latest revision. Returns KeyNotFoundError when
	// the key does not exist.
	GetRevision(ctx context.Context, key string) (*KeyValue, error)

	// GetRevisionWithConsistency retrieves a key-value pair with full
	// MVCC revision metadata at the specified consistency level.
	// Returns KeyNotFoundError when the key does not exist.
	GetRevisionWithConsistency(ctx context.Context, key string, opts consistency.ReadOptions) (*KeyValue, error)

	// GetAtRevision retrieves a key-value pair as it existed at the
	// specified historical revision. Returns RevisionCompactedError
	// when the revision has been compacted, and KeyNotFoundError
	// when the key did not exist at that revision.
	GetAtRevision(ctx context.Context, key string, revision int64) (*KeyValue, error)

	// GetAtRevisionWithConsistency retrieves a key-value pair at a
	// specific historical revision with the specified consistency level.
	// Returns RevisionCompactedError when the revision has been compacted,
	// and KeyNotFoundError when the key did not exist at that revision.
	GetAtRevisionWithConsistency(ctx context.Context, key string, revision int64, opts consistency.ReadOptions) (*KeyValue, error)

	// Range returns key-value pairs in the half-open interval
	// [start, end). When end is nil, only the key matching start is
	// returned. The total count of matching keys (before any limit)
	// and the MVCC revision the read was performed at are returned
	// alongside the results.
	Range(ctx context.Context, start, end []byte, opts ...RangeOption) ([]*KeyValue, int64, int64, error)

	// RangeWithConsistency returns key-value pairs in the half-open
	// interval [start, end) with the specified consistency level.
	// When end is nil, only the key matching start is returned. The
	// total count of matching keys and the MVCC revision the read was
	// performed at are returned alongside the results.
	RangeWithConsistency(ctx context.Context, start, end []byte, opts consistency.ReadOptions, rangeOpts ...RangeOption) ([]*KeyValue, int64, int64, error)

	// Compact discards this service's keyspace's MVCC history at or below
	// revision -- one database's, never the store's -- reclaiming storage.
	// Compacted revisions can no longer be read via GetAtRevision or watched
	// via WithStartRevision. The raw shard service has no keyspace of its own
	// and refuses with *CompactScopeRequiredError.
	Compact(ctx context.Context, revision int64) error

	// CurrentRevision returns the latest committed MVCC revision.
	CurrentRevision(ctx context.Context) (int64, error)

	// RestoreToRevision returns a bounded set of user keys to the value they
	// held at an earlier revision by proposing new writes (a logical undo).
	// Committed history is never discarded. Exactly one of the request's
	// Prefix and Keys must be set — an unscoped request is refused — and the
	// internal key namespace is never restorable.
	//
	// It is part of this interface, rather than a capability reachable only
	// on the concrete service, so that every wrapper in the write path is
	// forced by the compile-time interface check to implement it: a
	// tenant/database-namespaced or quota-accounted view that inherited a
	// restore it did not confine to its own keyspace would be a cross-tenant
	// write primitive.
	RestoreToRevision(ctx context.Context, req *RestoreRevisionRequest) (*RestoreRevisionResult, error)
}

// ---------------------------------------------------------------------------
// Error interfaces for cross-package error matching
// ---------------------------------------------------------------------------
//
// These interfaces allow the service layer to translate errors from the
// MVCC store without importing the mvcc package, preventing import cycles.
// The mvcc package's error types naturally satisfy these interfaces.

// keyNotFoundErr matches errors that carry a missing key name.
type keyNotFoundErr interface {
	error
	// KeyNotFound returns the key that was not found.
	KeyNotFound() string
}

// revisionCompactedErr matches errors about compacted revisions.
type revisionCompactedErr interface {
	error
	// RevisionCompacted returns the requested and compacted revisions.
	RevisionCompacted() (requested, compacted int64)
}

// revisionNotFoundErr matches errors about missing revisions.
type revisionNotFoundErr interface {
	error
	// RevisionNotFound returns the key and missing revision.
	RevisionNotFound() (key string, revision int64)
}

// changeIndexUnsupportedErr matches the refusal a backend returns when it
// maintains no durable revision index and therefore cannot report which keys
// changed in a revision window. It is the contract an MVCCStore injected into
// a state machine (statemachine.WithKVMVCCStore) answers ScanChanges with when
// it keeps no such index.
type changeIndexUnsupportedErr interface {
	error
	// ScanChangesUnsupported marks the error as that refusal.
	ScanChangesUnsupported()
}

// ---------------------------------------------------------------------------
// MVCCKVService implementation
// ---------------------------------------------------------------------------

// MVCCKVService implements MVCCKVServicer backed by a QuicRaft host running
// an MVCCStateMachine. Write operations are proposed through Raft consensus
// using the extended wire protocol. Read operations use linearizable reads
// via SyncRead with typed MVCC query objects.
type MVCCKVService struct {
	host    Host
	shardID uint64

	// noRevisionHistory is set when the shard's state machine keeps no MVCC
	// revision history (see WithoutRevisionHistory).
	noRevisionHistory bool

	// dedicatedKeyspace is set when the shard is one database's whole
	// keyspace (WithDedicatedKeyspace); only then is the empty compaction
	// prefix a database's.
	dedicatedKeyspace bool

	sqlData sqlDataRecord
}

// MVCCKVServiceOption configures an MVCCKVService.
type MVCCKVServiceOption func(*MVCCKVService)

// WithoutRevisionHistory declares that the shard's state machine keeps no
// MVCC revision history -- the default pebble state machine. It applies a
// lease-attached put and attaches the lease, but has no revision to report
// and serves no revision query, so PutWithLease reports the write without
// reading it back. The composer knows the state machine it configured
// (statemachine.CapabilityMVCC in its descriptor) and declares it; the
// service never infers it from a failed read.
func WithoutRevisionHistory() MVCCKVServiceOption {
	return func(s *MVCCKVService) { s.noRevisionHistory = true }
}

// RevisionHistoryReporter is implemented by an MVCC servicer that knows
// whether its state machine keeps revision history. A surface whose answers
// are revisions -- the etcd API -- refuses to serve over one that does not.
type RevisionHistoryReporter interface {
	KeepsRevisionHistory() bool
}

var _ RevisionHistoryReporter = (*MVCCKVService)(nil)

// LeaderReporter is implemented by an MVCC service that can say whether
// the Raft group behind it currently has a leader. The etcd API answers a
// require-leader watch from it.
type LeaderReporter interface {
	HasLeader() bool
}

var _ LeaderReporter = (*MVCCKVService)(nil)

// HasLeader reports whether the service's shard currently has a leader.
func (s *MVCCKVService) HasLeader() bool {
	if s == nil || s.host == nil {
		return false
	}
	_, ok, err := s.host.LeaderID(s.shardID)
	return err == nil && ok
}

// ReportsLeader reports whether svc's Raft group has a leader. Only a
// positive report counts: a nil service, or one that cannot say, has no
// leader to vouch for a require-leader stream.
func ReportsLeader(svc any) bool {
	if svc == nil {
		return false
	}
	r, ok := svc.(LeaderReporter)
	return ok && r.HasLeader()
}

// ZeroNamespaceReporter is implemented by an MVCC service that can say
// whether the store behind it keeps the 0x00 key namespace for its own
// records, refusing a client key or range that begins there. The etcd API
// reads it before it proposes a transaction, so the ranges it sends start at
// the lowest key the store addresses and one transaction is one proposal.
type ZeroNamespaceReporter interface {
	ReservesZeroNamespace() bool
}

var _ ZeroNamespaceReporter = (*MVCCKVService)(nil)

// ReservesZeroNamespace reports true: the MVCC state machine stores a user
// key raw and keeps the keys that begin with 0x00 for its own records.
func (s *MVCCKVService) ReservesZeroNamespace() bool {
	return true
}

// ReservesZeroNamespace reports whether the store behind svc keeps the 0x00
// key namespace for its own records. A service that cannot say is taken to
// keep it, as the state machine a raw service reaches does.
func ReservesZeroNamespace(svc any) bool {
	r, ok := svc.(ZeroNamespaceReporter)
	return !ok || r.ReservesZeroNamespace()
}

// NewMVCCKVService creates a new MVCCKVServicer that operates on the specified
// shard. The shard must be running an MVCCStateMachine for MVCC operations
// to succeed.
func NewMVCCKVService(host Host, shardID uint64, opts ...MVCCKVServiceOption) MVCCKVServicer {
	s := &MVCCKVService{
		host:    host,
		shardID: shardID,
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// KeepsRevisionHistory reports whether the shard's state machine keeps MVCC
// revision history (false when the composer declared
// WithoutRevisionHistory).
func (s *MVCCKVService) KeepsRevisionHistory() bool {
	return !s.noRevisionHistory
}

// Put stores a key-value pair through Raft consensus with MVCC revision
// tracking. The value is stored with a zero lease ID.
func (s *MVCCKVService) Put(ctx context.Context, key string, value []byte) error {
	cmd, encErr := protocol.EncodeMVCCPut([]byte(key), value, 0)
	if encErr != nil {
		return &EncodeRequestError{Err: encErr}
	}
	if cmd, encErr = upgradeProbeCommand(s.host, s.shardID, key, value, cmd); encErr != nil {
		return &EncodeRequestError{Err: encErr}
	}
	if err := sqlKeyWriteAllowed(s.host, s.shardID, key); err != nil {
		return err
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

// PutIfAbsent stores value under key only when the key is absent, through the
// MVCC state machine.
//
// Like the base KV engine, the condition is evaluated inside the state machine
// at this entry's log position rather than on the proposer, so replicas cannot
// disagree and two racing proposers cannot both create the key.
//
// A declined write is a successful application reporting kv.ResultNotStored, so
// losing the race never stalls consensus.
func (s *MVCCKVService) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	cmd, encErr := protocol.EncodeMVCCPutIfAbsent([]byte(key), value, 0)
	if encErr != nil {
		return false, &EncodeRequestError{Err: encErr}
	}
	if err := sqlKeyWriteAllowed(s.host, s.shardID, key); err != nil {
		return false, err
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
// expected, evaluated inside the state machine. See KVService.CompareAndDelete.
func (s *MVCCKVService) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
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
// KVService.CompareAndSwap.
func (s *MVCCKVService) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	cmd, err := protocol.EncodeCompareAndSwap([]byte(key), expected, next)
	if err != nil {
		return false, &EncodeRequestError{Err: err}
	}
	if stores, err := s.sqlData.admitSwap(ctx, s.host, s.shardID, key, expected, s.Get); err != nil || !stores {
		return false, err
	}
	return proposeSwap(ctx, s.host, s.shardID, cmd)
}

// Get retrieves the latest value for a key with a linearizable read.
// Returns KeyNotFoundError when the key does not exist.
func (s *MVCCKVService) Get(ctx context.Context, key string) ([]byte, error) {
	result, err := s.host.SyncRead(ctx, s.shardID, MVCCGetQuery{Key: []byte(key)})
	if err != nil {
		return nil, s.translateReadError(err)
	}

	kv, ok := result.(*KeyValue)
	if !ok {
		return nil, &ReadError{Err: &unexpectedResultTypeError{}}
	}

	return kv.Value, nil
}

// Delete removes a key through Raft consensus with MVCC tombstone tracking.
func (s *MVCCKVService) Delete(ctx context.Context, key string) error {
	cmd, encErr := protocol.EncodeMVCCDelete([]byte(key))
	if encErr != nil {
		return &EncodeRequestError{Err: encErr}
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

// List returns sorted keys matching the given prefix with a linearizable
// read. Uses a range scan over metadata keys. Keys in the internal namespace
// (see IsInternalKey) are excluded unless the prefix itself lies inside a
// namespace whose owning subsystem enumerates it (see SkipInternalKeyFilter).
func (s *MVCCKVService) List(ctx context.Context, prefix string) ([]string, error) {
	// For MVCC, use a range query with KeysOnly to get all keys.
	var start, end []byte
	if prefix == "" {
		start = []byte{0x00}
		end = []byte{0xFF}
	} else {
		start = []byte(prefix)
		end = prefixEnd(start)
	}

	result, err := s.host.SyncRead(ctx, s.shardID, MVCCRangeQuery{
		Start:    start,
		End:      end,
		KeysOnly: true,
	})
	if err != nil {
		return nil, s.translateReadError(err)
	}

	rr, ok := result.(*MVCCRangeResult)
	if !ok {
		return nil, &ReadError{Err: &unexpectedResultTypeError{}}
	}

	return rangeResultKeys(rr, prefix), nil
}

// ListAll returns sorted keys matching the given prefix with a linearizable
// read and WITHOUT the internal-key discovery guard. See KVServicer.ListAll
// for why it exists and who may call it.
func (s *MVCCKVService) ListAll(ctx context.Context, prefix string) ([]string, error) {
	var start, end []byte
	if prefix == "" {
		start = []byte{0x00}
		end = []byte{0xFF}
	} else {
		start = []byte(prefix)
		end = prefixEnd(start)
	}

	result, err := s.host.SyncRead(ctx, s.shardID, MVCCRangeQuery{
		Start:    start,
		End:      end,
		KeysOnly: true,
	})
	if err != nil {
		return nil, s.translateReadError(err)
	}

	rr, ok := result.(*MVCCRangeResult)
	if !ok {
		return nil, &ReadError{Err: &unexpectedResultTypeError{}}
	}

	return rangeResultKeysUnfiltered(rr), nil
}

// Scan returns all key-value pairs matching the given prefix. Uses a
// PrefixQuery for compatibility with the basic FastStateMachine. Internal
// keys in the internal namespace are excluded from the results unless the
// prefix itself lies inside a namespace whose owning subsystem enumerates it.
func (s *MVCCKVService) Scan(ctx context.Context, prefix string) (map[string][]byte, error) {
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
// latency. Returns KeyNotFoundError when the key does not exist.
func (s *MVCCKVService) GetStale(ctx context.Context, key string) ([]byte, error) {
	result, err := s.host.StaleRead(ctx, s.shardID, MVCCGetQuery{Key: []byte(key)})
	if err != nil {
		return nil, s.translateReadError(err)
	}

	kv, ok := result.(*KeyValue)
	if !ok {
		return nil, &ReadError{Err: &unexpectedResultTypeError{}}
	}

	return kv.Value, nil
}

// ListStale returns sorted keys matching the given prefix from the local
// state machine without Raft coordination. Returns potentially stale data
// but with sub-millisecond latency. Keys in the internal namespace are
// excluded unless the prefix itself lies inside a namespace whose owning
// subsystem enumerates it.
func (s *MVCCKVService) ListStale(ctx context.Context, prefix string) ([]string, error) {
	var start, end []byte
	if prefix == "" {
		start = []byte{0x00}
		end = []byte{0xFF}
	} else {
		start = []byte(prefix)
		end = prefixEnd(start)
	}

	result, err := s.host.StaleRead(ctx, s.shardID, MVCCRangeQuery{
		Start:    start,
		End:      end,
		KeysOnly: true,
	})
	if err != nil {
		return nil, s.translateReadError(err)
	}

	rr, ok := result.(*MVCCRangeResult)
	if !ok {
		return nil, &ReadError{Err: &unexpectedResultTypeError{}}
	}

	return rangeResultKeys(rr, prefix), nil
}

// ScanStale returns all key-value pairs matching the given prefix from the
// local state machine without Raft coordination. Returns potentially stale
// data but with sub-millisecond latency. Keys in the internal namespace are
// excluded unless the prefix itself lies inside a namespace whose owning
// subsystem enumerates it.
func (s *MVCCKVService) ScanStale(ctx context.Context, prefix string) (map[string][]byte, error) {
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

// PutWithMode stores a key-value pair with the specified write durability
// through Raft consensus with MVCC revision tracking. The value is stored
// with a zero lease ID.
func (s *MVCCKVService) PutWithMode(ctx context.Context, key string, value []byte, mode writemode.Mode) error {
	cmd, encErr := protocol.EncodeMVCCPut([]byte(key), value, 0)
	if encErr != nil {
		return &EncodeRequestError{Err: encErr}
	}
	if err := sqlKeyWriteAllowed(s.host, s.shardID, key); err != nil {
		return err
	}
	result, err := proposeWithMode(ctx, s.host, s.shardID, cmd, mode)
	if err != nil {
		return translateProposeError(err)
	}
	if resultErr := checkResultError(result); resultErr != nil {
		return resultErr
	}
	return nil
}

// DeleteWithMode removes a key with the specified write durability through
// Raft consensus with MVCC tombstone tracking.
func (s *MVCCKVService) DeleteWithMode(ctx context.Context, key string, mode writemode.Mode) error {
	cmd, encErr := protocol.EncodeMVCCDelete([]byte(key))
	if encErr != nil {
		return &EncodeRequestError{Err: encErr}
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

// GetWithConsistency retrieves the latest value for a key with the specified
// consistency level. Returns KeyNotFoundError when the key does not exist.
func (s *MVCCKVService) GetWithConsistency(ctx context.Context, key string, opts consistency.ReadOptions) ([]byte, error) {
	result, err := s.host.ReadWithConsistency(ctx, s.shardID, MVCCGetQuery{Key: []byte(key)}, opts)
	if err != nil {
		return nil, s.translateReadError(err)
	}

	kv, ok := result.(*KeyValue)
	if !ok {
		return nil, &ReadError{Err: &unexpectedResultTypeError{}}
	}

	return kv.Value, nil
}

// ListWithConsistency returns sorted keys matching the given prefix with
// the specified consistency level. Keys in the internal namespace are excluded
// unless the prefix itself lies inside a namespace whose owning subsystem
// enumerates it.
func (s *MVCCKVService) ListWithConsistency(ctx context.Context, prefix string, opts consistency.ReadOptions) ([]string, error) {
	var start, end []byte
	if prefix == "" {
		start = []byte{0x00}
		end = []byte{0xFF}
	} else {
		start = []byte(prefix)
		end = prefixEnd(start)
	}

	result, err := s.host.ReadWithConsistency(ctx, s.shardID, MVCCRangeQuery{
		Start:    start,
		End:      end,
		KeysOnly: true,
	}, opts)
	if err != nil {
		return nil, s.translateReadError(err)
	}

	rr, ok := result.(*MVCCRangeResult)
	if !ok {
		return nil, &ReadError{Err: &unexpectedResultTypeError{}}
	}

	return rangeResultKeys(rr, prefix), nil
}

// ScanWithConsistency returns all key-value pairs matching the given prefix
// with the specified consistency level. Keys in the internal namespace are
// excluded unless the prefix itself lies inside a namespace whose owning
// subsystem enumerates it.
func (s *MVCCKVService) ScanWithConsistency(ctx context.Context, prefix string, opts consistency.ReadOptions) (map[string][]byte, error) {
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
func (s *MVCCKVService) ExistsWithConsistency(ctx context.Context, key string, opts consistency.ReadOptions) (bool, error) {
	_, err := s.host.ReadWithConsistency(ctx, s.shardID, MVCCGetQuery{Key: []byte(key)}, opts)
	if err != nil {
		var knf keyNotFoundErr
		if errors.As(err, &knf) {
			return false, nil
		}
		return false, s.translateReadError(err)
	}
	return true, nil
}

// ---------------------------------------------------------------------------
// MVCC-specific operations
// ---------------------------------------------------------------------------

// PutWithLease stores a key-value pair with an attached lease through Raft
// consensus. Returns the resulting KeyValue with full revision metadata, or,
// on a state machine that keeps no revision history, the key, value and
// lease it wrote (see leasedPutResult).
func (s *MVCCKVService) PutWithLease(ctx context.Context, key string, value []byte, leaseID int64) (*KeyValue, error) {
	cmd, encErr := protocol.EncodeMVCCPut([]byte(key), value, leaseID)
	if encErr != nil {
		return nil, &EncodeRequestError{Err: encErr}
	}
	if err := sqlKeyWriteAllowed(s.host, s.shardID, key); err != nil {
		return nil, err
	}
	result, err := propose(ctx, s.host, s.shardID, cmd)
	if err != nil {
		return nil, translateProposeError(err)
	}
	if resultErr := checkResultError(result); resultErr != nil {
		return nil, resultErr
	}

	return s.leasedPutResult(ctx, key, value, leaseID, result)
}

// PutWithLeaseAndMode stores a key-value pair with an attached lease and
// the specified write durability through Raft consensus. Returns what
// PutWithLease returns.
func (s *MVCCKVService) PutWithLeaseAndMode(ctx context.Context, key string, value []byte, leaseID int64, mode writemode.Mode) (*KeyValue, error) {
	cmd, encErr := protocol.EncodeMVCCPut([]byte(key), value, leaseID)
	if encErr != nil {
		return nil, &EncodeRequestError{Err: encErr}
	}
	if err := sqlKeyWriteAllowed(s.host, s.shardID, key); err != nil {
		return nil, err
	}
	result, err := proposeWithMode(ctx, s.host, s.shardID, cmd, mode)
	if err != nil {
		return nil, translateProposeError(err)
	}
	if resultErr := checkResultError(result); resultErr != nil {
		return nil, resultErr
	}

	return s.leasedPutResult(ctx, key, value, leaseID, result)
}

// presentKeyVersion is a present key's version on a state machine that keeps
// no revision history: its version compare reads 0 absent and 1 present.
const presentKeyVersion int64 = 1

// leasedPutResult reports an applied lease-attached put. A state machine
// with revision history returns the write's revision in result.Value, and
// the write is read back at it for its full metadata. A state machine
// without one -- declared with WithoutRevisionHistory; the default pebble
// state machine -- applies the put and attaches the lease just the same,
// but has no revision to report: the put is reported as the key, value and
// lease it wrote, with zero revisions, and nothing is read back. Its version
// is 1, the version such a state machine's transaction compares read for a
// present key (protocol.CompareHolds: presence is its only version), so a
// read-then-compare-and-set on the reported version holds there too.
func (s *MVCCKVService) leasedPutResult(ctx context.Context, key string, value []byte, leaseID int64, result sm.Result) (*KeyValue, error) {
	if s.noRevisionHistory {
		return &KeyValue{Key: []byte(key), Value: value, LeaseID: leaseID, Version: presentKeyVersion}, nil
	}
	readResult, err := s.host.SyncRead(ctx, s.shardID, MVCCGetAtRevisionQuery{
		Key:      []byte(key),
		Revision: int64(result.Value),
	})
	if err != nil {
		return nil, s.translateReadError(err)
	}
	kv, ok := readResult.(*KeyValue)
	if !ok {
		return nil, &ReadError{Err: &unexpectedResultTypeError{}}
	}
	return kv, nil
}

// GetRevision retrieves a key-value pair with full MVCC revision metadata
// at the latest revision using a linearizable read.
func (s *MVCCKVService) GetRevision(ctx context.Context, key string) (*KeyValue, error) {
	result, err := s.host.SyncRead(ctx, s.shardID, MVCCGetQuery{Key: []byte(key)})
	if err != nil {
		return nil, s.translateReadError(err)
	}

	kv, ok := result.(*KeyValue)
	if !ok {
		return nil, &ReadError{Err: &unexpectedResultTypeError{}}
	}

	return kv, nil
}

// GetRevisionWithConsistency retrieves a key-value pair with full MVCC
// revision metadata at the specified consistency level. Returns
// KeyNotFoundError when the key does not exist.
func (s *MVCCKVService) GetRevisionWithConsistency(ctx context.Context, key string, opts consistency.ReadOptions) (*KeyValue, error) {
	result, err := s.host.ReadWithConsistency(ctx, s.shardID, MVCCGetQuery{Key: []byte(key)}, opts)
	if err != nil {
		return nil, s.translateReadError(err)
	}

	kv, ok := result.(*KeyValue)
	if !ok {
		return nil, &ReadError{Err: &unexpectedResultTypeError{}}
	}

	return kv, nil
}

// GetAtRevision retrieves a key-value pair at a specific historical revision
// using a linearizable read.
func (s *MVCCKVService) GetAtRevision(ctx context.Context, key string, revision int64) (*KeyValue, error) {
	result, err := s.host.SyncRead(ctx, s.shardID, MVCCGetAtRevisionQuery{
		Key:      []byte(key),
		Revision: revision,
	})
	if err != nil {
		return nil, s.translateReadError(err)
	}

	kv, ok := result.(*KeyValue)
	if !ok {
		return nil, &ReadError{Err: &unexpectedResultTypeError{}}
	}

	return kv, nil
}

// GetAtRevisionWithConsistency retrieves a key-value pair at a specific
// historical revision with the specified consistency level. Returns
// RevisionCompactedError when the revision has been compacted, and
// KeyNotFoundError when the key did not exist at that revision.
func (s *MVCCKVService) GetAtRevisionWithConsistency(ctx context.Context, key string, revision int64, opts consistency.ReadOptions) (*KeyValue, error) {
	result, err := s.host.ReadWithConsistency(ctx, s.shardID, MVCCGetAtRevisionQuery{
		Key:      []byte(key),
		Revision: revision,
	}, opts)
	if err != nil {
		return nil, s.translateReadError(err)
	}

	kv, ok := result.(*KeyValue)
	if !ok {
		return nil, &ReadError{Err: &unexpectedResultTypeError{}}
	}

	return kv, nil
}

// Range returns key-value pairs in the half-open interval [start, end)
// using a linearizable read.
func (s *MVCCKVService) Range(ctx context.Context, start, end []byte, opts ...RangeOption) ([]*KeyValue, int64, int64, error) {
	// Apply functional options to build flat query fields.
	var ro RangeOptions
	for _, o := range opts {
		o(&ro)
	}
	result, err := s.host.SyncRead(ctx, s.shardID, MVCCRangeQuery{
		Start:      start,
		End:        end,
		Revision:   ro.Revision,
		Limit:      ro.Limit,
		CountOnly:  ro.CountOnly,
		KeysOnly:   ro.KeysOnly,
		SortOrder:  ro.SortOrder,
		SortTarget: ro.SortTarget,
		Page:       ro.Page,
	})
	if err != nil {
		return nil, 0, 0, s.translateReadError(err)
	}

	rr, ok := result.(*MVCCRangeResult)
	if !ok {
		return nil, 0, 0, &ReadError{Err: &unexpectedResultTypeError{}}
	}

	return rr.KeyValues, rr.Count, rr.Revision, nil
}

// RangeWithConsistency returns key-value pairs in the half-open interval
// [start, end) with the specified consistency level.
func (s *MVCCKVService) RangeWithConsistency(ctx context.Context, start, end []byte, opts consistency.ReadOptions, rangeOpts ...RangeOption) ([]*KeyValue, int64, int64, error) {
	// Apply functional options to build flat query fields.
	var ro RangeOptions
	for _, o := range rangeOpts {
		o(&ro)
	}
	result, err := s.host.ReadWithConsistency(ctx, s.shardID, MVCCRangeQuery{
		Start:      start,
		End:        end,
		Revision:   ro.Revision,
		Limit:      ro.Limit,
		CountOnly:  ro.CountOnly,
		KeysOnly:   ro.KeysOnly,
		SortOrder:  ro.SortOrder,
		SortTarget: ro.SortTarget,
		Page:       ro.Page,
	}, opts)
	if err != nil {
		return nil, 0, 0, s.translateReadError(err)
	}

	rr, ok := result.(*MVCCRangeResult)
	if !ok {
		return nil, 0, 0, &ReadError{Err: &unexpectedResultTypeError{}}
	}

	return rr.KeyValues, rr.Count, rr.Revision, nil
}

// Compact refuses with *CompactScopeRequiredError. This service is the raw
// shard, shared on the system store by every prefix-isolated tenant, and
// compacting it whole would discard every tenant's history. A database is
// compacted through its namespaced view, which calls CompactPrefix with the
// database's own prefix.
func (s *MVCCKVService) Compact(context.Context, int64) error {
	return &CompactScopeRequiredError{}
}

// PrefixCompactor compacts the MVCC history of the keys under one prefix. It
// is the seam a database's namespaced view compacts through: the view, not
// the caller, supplies the prefix.
type PrefixCompactor interface {
	// CompactPrefix discards the history at or below revision of the keys
	// beginning with prefix, keeping each key's current state.
	CompactPrefix(ctx context.Context, prefix string, revision int64) error
}

// Compile-time interface check.
var _ PrefixCompactor = (*MVCCKVService)(nil)

// PrefixMover publishes a staged set of keys by moving them, server side, at
// one revision: the sqlite-vfs staged-commit publish (Q2 A of
// docs/decisions/sqlite-vfs-build.md, Tenant Agent ruling 1115). The
// namespace, hard-confinement and quota wrappers rewrite it; a wrapper whose
// inner servicer has none answers *PrefixMoveUnsupportedError rather than
// falling back to per-key writes.
type PrefixMover interface {
	// MovePrefix moves every live key under req.Src to req.Dst + (the key
	// without req.Src), deletes the source keys and applies req.Ops, all at
	// one new revision, which it returns. A live source count that differs
	// from req.ExpectedKeys writes nothing.
	MovePrefix(ctx context.Context, req *MovePrefixRequest) (int64, error)
}

// MovePrefixRequest is one prefix-move publish. Src and Dst are non-empty and
// neither is a prefix of the other; ExpectedKeys is at least 1; Ops holds
// only OpPut and OpDelete without a RangeEnd (the page store's meta update
// and truncated-page deletes), applied after the move, so a later op on the
// same key wins.
type MovePrefixRequest struct {
	Src, Dst     string
	ExpectedKeys int64
	Ops          []Op
	// Compares is the publisher's read set, evaluated at apply before the
	// source is read: the first that does not hold refuses the whole move
	// with a *WriteGuardRefusedError naming its key, and nothing is written.
	Compares []Compare
}

// Compile-time interface check.
var _ PrefixMover = (*MVCCKVService)(nil)

// ValidateMovePrefix refuses a request that is not a well-formed prefix move,
// with a *PrefixMoveInvalidError, before anything is proposed.
// allFF reports whether every byte of s is 0xff: such a prefix has no
// exclusive end key, so no range scan can list the keys under it.
func allFF(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] != 0xff {
			return false
		}
	}
	return true
}

func ValidateMovePrefix(req *MovePrefixRequest) error {
	if req == nil {
		return &PrefixMoveInvalidError{Reason: "no request"}
	}
	invalid := func(reason string) error {
		return &PrefixMoveInvalidError{Src: req.Src, Dst: req.Dst, Reason: reason}
	}
	switch {
	case req.Src == "" || req.Dst == "":
		return invalid("empty prefix")
	case strings.HasPrefix(req.Src, req.Dst) || strings.HasPrefix(req.Dst, req.Src):
		return invalid("source and destination prefixes overlap")
	case req.ExpectedKeys < 1:
		return invalid("expected key count below 1")
	case allFF(req.Src):
		return invalid("source prefix has no upper bound (every byte is 0xff)")
	}
	for _, op := range req.Ops {
		if (op.Type != OpPut && op.Type != OpDelete) || len(op.RangeEnd) != 0 || len(op.Key) == 0 {
			return invalid("an extra op must be a put or a single-key delete")
		}
	}
	for _, c := range req.Compares {
		if len(c.Key) == 0 {
			return invalid("a compare must name a key")
		}
	}
	return nil
}

// MovePrefix proposes protocol.OpMVCCMovePrefix once the request validates
// and the group's feature gate reports every replica can apply it
// (*feature.NotActiveError otherwise), and returns the revision it committed
// at.
func (s *MVCCKVService) MovePrefix(ctx context.Context, req *MovePrefixRequest) (int64, error) {
	if err := ValidateMovePrefix(req); err != nil {
		return 0, err
	}
	if gated, ok := s.host.(FeatureGatedHost); ok && !gated.FeatureEnabled(s.shardID, featuregate.PrefixMove) {
		// Nothing was proposed: the refusal is proven not stored.
		return 0, markNotStored(&feature.NotActiveError{Feature: featuregate.PrefixMove, ShardID: s.shardID})
	}
	ops := make([][]byte, len(req.Ops))
	for i, op := range req.Ops {
		encoded, err := encodeServiceOp(Op{Type: op.Type, Key: op.Key, Value: op.Value, LeaseID: op.LeaseID})
		if err != nil {
			return 0, &EncodeRequestError{Err: err}
		}
		ops[i] = encoded
	}
	compares := make([][]byte, len(req.Compares))
	for i, c := range req.Compares {
		encoded, err := protocol.EncodeCompare(c.Key, byte(c.Target), byte(c.Result), c.Value, c.Version, c.CreateRevision, c.ModRevision)
		if err != nil {
			return 0, &EncodeRequestError{Err: err}
		}
		compares[i] = encoded
	}
	// command encodes the move of expected keys, pinned to the source keys
	// named: each must still be live when the move applies.
	command := func(expected int64, pinned []string) ([]byte, error) {
		all := slices.Clip(compares)
		for _, key := range pinned {
			live, err := protocol.EncodeCompare([]byte(key), byte(CompareVersion), byte(CompareGreater), nil, 0, 0, 0)
			if err != nil {
				return nil, &EncodeRequestError{Err: err}
			}
			all = append(all, live)
		}
		cmd, err := protocol.EncodeMVCCMovePrefix([]byte(req.Src), []byte(req.Dst), expected, ops, all)
		if err != nil {
			return nil, &EncodeRequestError{Err: err}
		}
		return cmd, nil
	}
	cmd, err := command(req.ExpectedKeys, nil)
	if err != nil {
		return 0, err
	}
	if !sqlDataSupported || !canHoldSQLData(req.Dst) || writesSQLData(req.Ops) {
		if err := sqlOpsWriteAllowed(s.host, s.shardID, req.Ops); err != nil {
			return 0, err
		}
		return s.proposeMove(ctx, cmd)
	}
	return s.moveWithSQLCheck(ctx, req, cmd, command)
}

// proposeMove proposes cmd, an encoded prefix move, and returns the revision
// it committed at.
func (s *MVCCKVService) proposeMove(ctx context.Context, cmd []byte) (int64, error) {
	result, err := propose(ctx, s.host, s.shardID, cmd)
	if err != nil {
		return 0, translateProposeError(err)
	}
	if resultErr := checkResultError(result); resultErr != nil {
		return 0, resultErr
	}
	return int64(result.Value), nil //nolint:gosec // G115: the engine answers a revision, a non-negative int64
}

const (
	// maxPinnedMoveKeys and maxPinnedMoveBytes bound the source keys a move
	// lists and pins, and the command that carries them: half a Raft entry.
	maxPinnedMoveKeys  = 4096
	maxPinnedMoveBytes = int(quicraftproto.MaxEntrySize) / 2

	// maxMoveChecks bounds how often a move lists its source again after a
	// listed key went away.
	maxMoveChecks = 3
)

// moveWithSQLCheck proposes cmd, the move req asks for, whose destination can
// hold SQL data. It asks the host for SQL data only when a moved key becomes
// a SQL key. cmd encoded for other counts and pinned keys is command's.
//
// Once the host admits SQL data there is nothing to find out. Before that the
// service lists the source, and when no listed key becomes a SQL key it
// proposes the move pinned to the listed keys. The state machine then moves
// the keys only if each listed one is live and there are exactly as many live
// keys as were listed, so it moves the listed keys and no other. It decides
// that in the same apply that moves them, on a standalone node and on every
// replica of a group alike: a key written to the source after the listing
// refuses the move and is never moved unchecked.
//
// A source with more keys than a command can pin, or one that keeps losing
// keys, counts as one that holds SQL data.
func (s *MVCCKVService) moveWithSQLCheck(ctx context.Context, req *MovePrefixRequest, cmd []byte, command func(expected int64, pinned []string) ([]byte, error)) (int64, error) {
	var refused error
	if !s.sqlData.decidesFirst(s.host) {
		if refused = s.sqlData.admit(s.host, s.shardID); refused == nil {
			return s.proposeMove(ctx, cmd)
		}
	}
	for range maxMoveChecks {
		keys, whole, err := s.moveSourceKeys(ctx, req.Src)
		if err != nil {
			return 0, markNotStored(err)
		}
		if !whole {
			break
		}
		if int64(len(keys)) != req.ExpectedKeys {
			return 0, s.refuseMove(ctx, req, int64(len(keys)), command)
		}
		if slices.ContainsFunc(keys, func(key string) bool { return isSQLDataKey(req.Dst + key[len(req.Src):]) }) {
			break
		}
		pinned, err := command(req.ExpectedKeys, keys)
		if err != nil {
			return 0, err
		}
		if len(pinned) > maxPinnedMoveBytes {
			break
		}
		revision, err := s.proposeMove(ctx, pinned)
		var guard *WriteGuardRefusedError
		if !errors.As(err, &guard) || !slices.Contains(keys, guard.Key) ||
			slices.ContainsFunc(req.Compares, func(c Compare) bool { return string(c.Key) == guard.Key }) {
			return revision, err
		}
	}
	if refused != nil {
		return 0, refused
	}
	if err := s.sqlData.admit(s.host, s.shardID); err != nil {
		return 0, err
	}
	return s.proposeMove(ctx, cmd)
}

// moveSourceKeys lists the live keys a move of src takes, as the state
// machine counts them: the reserved and the vector namespace never move.
// whole is false when there are more than maxPinnedMoveKeys.
func (s *MVCCKVService) moveSourceKeys(ctx context.Context, src string) (keys []string, whole bool, err error) {
	result, err := s.host.SyncRead(ctx, s.shardID, MVCCRangeQuery{
		Start:    []byte(src),
		End:      prefixEnd([]byte(src)),
		Limit:    maxPinnedMoveKeys + 1,
		KeysOnly: true,
	})
	if err != nil {
		return nil, false, s.translateReadError(err)
	}
	listed, ok := result.(*MVCCRangeResult)
	if !ok {
		return nil, false, &ReadError{Err: &unexpectedResultTypeError{}}
	}
	if len(listed.KeyValues) > maxPinnedMoveKeys {
		return nil, false, nil
	}
	return slices.DeleteFunc(rangeResultKeysUnfiltered(listed), func(key string) bool {
		return statemachine.IsReservedKey([]byte(key)) || vector.IsForgedKey([]byte(key))
	}), true, nil
}

// refuseMove answers a move whose source held live keys instead of the
// expected count. It proposes the move for a count no source reaches, so the
// state machine still answers the request's compares and write guard first,
// and moves nothing whatever is written in between.
func (s *MVCCKVService) refuseMove(ctx context.Context, req *MovePrefixRequest, live int64, command func(expected int64, pinned []string) ([]byte, error)) error {
	never, err := command(math.MaxInt64, nil)
	if err != nil {
		return err
	}
	_, err = s.proposeMove(ctx, never)
	var conflict *CommandConflictError
	if err != nil && !errors.As(err, &conflict) {
		return err
	}
	return &CommandConflictError{Message: fmt.Sprintf("move prefix: %d live keys under the source, expected %d", live, req.ExpectedKeys)}
}

// NodeKeyspaceCompactor compacts the node keyspace: every key outside all
// "<tenant>/<db>/" namespaces -- the node's own internal records and the
// system tenant's raw keyspace. It is a platform act; no key with a database
// namespace is ever touched. Only the raw shard service implements it, and
// only the node's own compaction scheduler, driven by the platform's
// configuration file, calls it.
type NodeKeyspaceCompactor interface {
	// CompactNodeKeyspace discards the node keyspace's history at or below
	// revision, keeping each key's current state.
	CompactNodeKeyspace(ctx context.Context, revision int64) error
}

// Compile-time interface check.
var _ NodeKeyspaceCompactor = (*MVCCKVService)(nil)

// CompactNodeKeyspace discards, through Raft consensus, the node keyspace's
// history at or below revision. It is validated and gated exactly as
// CompactPrefix is (featuregate.NodeCompaction), and the state machine skips
// every key with a database namespace.
func (s *MVCCKVService) CompactNodeKeyspace(ctx context.Context, revision int64) error {
	if revision < 1 {
		return &CompactRevisionInvalidError{Revision: revision}
	}
	if gated, ok := s.host.(FeatureGatedHost); ok && !gated.FeatureEnabled(s.shardID, featuregate.NodeCompaction) {
		return &feature.NotActiveError{Feature: featuregate.NodeCompaction, ShardID: s.shardID}
	}
	cmd, encErr := protocol.EncodeMVCCCompactNode(revision)
	if encErr != nil {
		return &EncodeRequestError{Err: encErr}
	}
	result, err := propose(ctx, s.host, s.shardID, cmd)
	if err != nil {
		return translateProposeError(err)
	}
	return checkResultError(result)
}

// CompactPrefix discards, through Raft consensus, the history at or below
// revision of the keys beginning with prefix. It is called by a database's
// namespaced view with the database's own "<tenant>/<database>/" prefix, or
// with the empty prefix for a dedicated shard that is one database's whole
// keyspace.
//
// Any other prefix is refused before anything is proposed
// (*CompactPrefixInvalidError): it could span several databases or part of
// one. A revision below 1 is refused before anything is proposed too; a
// revision above the current one, or at or below the database's floor, is
// refused by the state machine (*CompactRevisionFutureError,
// *RevisionCompactedError) and changes nothing. The command is proposed only
// once the group's feature gate reports every replica can apply it
// (*feature.NotActiveError otherwise).
func (s *MVCCKVService) CompactPrefix(ctx context.Context, prefix string, revision int64) error {
	if !isDatabaseKeyspace(prefix) || !s.ownsWholeStore(prefix) {
		return &CompactPrefixInvalidError{Prefix: prefix}
	}
	if revision < 1 {
		return &CompactRevisionInvalidError{Revision: revision}
	}
	if gated, ok := s.host.(FeatureGatedHost); ok && !gated.FeatureEnabled(s.shardID, featuregate.PrefixCompaction) {
		return &feature.NotActiveError{Feature: featuregate.PrefixCompaction, ShardID: s.shardID}
	}
	cmd, encErr := protocol.EncodeMVCCCompactPrefix([]byte(prefix), revision)
	if encErr != nil {
		return &EncodeRequestError{Err: encErr}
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

// isDatabaseKeyspace reports whether prefix is exactly one database's
// keyspace: a "<tenant>/<database>/" namespace, or the empty prefix of a
// store that is one database's own.
func isDatabaseKeyspace(prefix string) bool {
	if prefix == "" {
		return true
	}
	ns, ok := tenantid.NamespaceOf([]byte(prefix))
	return ok && len(ns) == len(prefix)
}

// CurrentRevision returns the latest committed MVCC revision using a
// linearizable read.
func (s *MVCCKVService) CurrentRevision(ctx context.Context) (int64, error) {
	result, err := s.host.SyncRead(ctx, s.shardID, MVCCRevisionQuery{})
	if err != nil {
		return 0, s.translateReadError(err)
	}

	rev, ok := result.(int64)
	if !ok {
		return 0, &ReadError{Err: &unexpectedResultTypeError{}}
	}

	return rev, nil
}

// PutEntity stores a typed entity through MVCC-aware Raft consensus.
func (s *MVCCKVService) PutEntity(ctx context.Context, req *PutEntityRequest) (*PutEntityResponse, error) {
	if err := validateEntityWrite(req.EntityType, req.ID, req.Data); err != nil {
		return nil, err
	}

	key := EntityKey(req.EntityType, req.ID)
	if err := s.Put(ctx, key, req.Data); err != nil {
		return nil, err
	}

	rev, _ := s.CurrentRevision(ctx)
	return &PutEntityResponse{
		Version:   1,
		Revision:  rev,
		Timestamp: time.Now().UnixNano(),
	}, nil
}

// GetEntity retrieves a typed entity with a linearizable read.
func (s *MVCCKVService) GetEntity(ctx context.Context, req *GetEntityRequest) (*GetEntityResponse, error) {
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

	rev, _ := s.CurrentRevision(ctx)
	return &GetEntityResponse{
		Data:      data,
		Version:   1,
		Revision:  rev,
		Timestamp: time.Now().UnixNano(),
	}, nil
}

// DeleteEntity removes a typed entity through MVCC-aware Raft consensus.
func (s *MVCCKVService) DeleteEntity(ctx context.Context, req *DeleteEntityRequest) (*DeleteEntityResponse, error) {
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

	rev, _ := s.CurrentRevision(ctx)
	return &DeleteEntityResponse{
		Deleted:  true,
		Revision: rev,
	}, nil
}

// ListEntities returns a paginated list of entity keys for a given type.
func (s *MVCCKVService) ListEntities(ctx context.Context, req *ListEntitiesRequest) (*ListEntitiesResponse, error) {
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

	typePrefix := entityPrefix(req.EntityType)
	stripped := make([]string, 0, len(allKeys))
	for _, k := range allKeys {
		stripped = append(stripped, strings.TrimPrefix(k, typePrefix))
	}

	totalCount := int64(len(stripped))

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

// rangeResultKeys projects an MVCC range result onto its keys and applies the
// internal-key filter for the enumeration rooted at prefix.
//
// The three keys-only range reads (List, ListStale, ListWithConsistency)
// differ only in how they issue the read, so the projection and the guard live
// here rather than three times over: the MVCC range path applies no filter of
// its own, which is exactly why forgetting it in one of the three would leak
// the internal keyspace through that one method alone.
func rangeResultKeys(rr *MVCCRangeResult, prefix string) []string {
	return FilterInternalKeys(rangeResultKeysUnfiltered(rr), prefix)
}

// rangeResultKeysUnfiltered extracts every key from a range result with no
// guard applied. It is the shared half of rangeResultKeys and ListAll, so the
// filtered and unfiltered enumerations cannot drift in how they read a range
// result -- only in whether they filter it.
func rangeResultKeysUnfiltered(rr *MVCCRangeResult) []string {
	keys := make([]string, 0, len(rr.KeyValues))
	for _, kv := range rr.KeyValues {
		keys = append(keys, string(kv.Key))
	}
	return keys
}

// translateReadError converts QuicRaft read errors and MVCC store errors
// to service-level typed errors. Uses error interfaces to avoid importing
// the mvcc package directly, preventing import cycles.
func (s *MVCCKVService) translateReadError(err error) error {
	// The state machine had no case at all for the query's dynamic type —
	// every MVCC-only query takes this shape when the shard is not running
	// raft.sm_type: mvcc. Checked first so this actionable refusal is never
	// shadowed by the generic *ReadError every other unmatched error falls
	// through to.
	var uqe unsupportedQueryTypeErr
	if errors.As(err, &uqe) && uqe.UnsupportedQueryType() {
		return &MVCCBackendRequiredError{Err: err}
	}

	// MVCC key not found.
	var knf keyNotFoundErr
	if errors.As(err, &knf) {
		return &KeyNotFoundError{Key: knf.KeyNotFound()}
	}

	// MVCC revision compacted.
	var rce revisionCompactedErr
	if errors.As(err, &rce) {
		requested, compacted := rce.RevisionCompacted()
		return &RevisionCompactedError{
			Requested: requested,
			Compacted: compacted,
		}
	}

	// MVCC revision not found.
	var rnf revisionNotFoundErr
	if errors.As(err, &rnf) {
		_, revision := rnf.RevisionNotFound()
		return &RevisionNotFoundError{Revision: revision}
	}

	// Not leader.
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

// prefixEnd computes the key immediately after the given prefix. Returns nil
// if the prefix is all 0xFF bytes.
func prefixEnd(prefix []byte) []byte {
	end := make([]byte, len(prefix))
	copy(end, prefix)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] < 0xFF {
			end[i]++
			return end[:i+1]
		}
	}
	return nil
}

// ownsWholeStore reports whether prefix may name a database on this shard: the
// empty prefix is the whole store, one database's only on a dedicated
// keyspace (WithDedicatedKeyspace). Every other prefix is unaffected.
func (s *MVCCKVService) ownsWholeStore(prefix string) bool {
	return prefix != "" || s.dedicatedKeyspace
}

// WithDedicatedKeyspace declares that the shard holds exactly one
// database's keyspace -- a dedicated raft group -- so the empty compaction
// prefix and compaction-state scope name that one database. Without it the
// shard is shared (the system shard, a volume tenant's host), where the empty
// prefix would be every database at once, and it is refused.
func WithDedicatedKeyspace() MVCCKVServiceOption {
	return func(s *MVCCKVService) { s.dedicatedKeyspace = true }
}
