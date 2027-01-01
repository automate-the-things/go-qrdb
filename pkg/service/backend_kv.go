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
	"bytes"
	"context"
	"errors"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/sqldatacheck"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// Compile-time check that BackendKVService implements KVServicer.
var _ KVServicer = (*BackendKVService)(nil)

// BackendKVService implements KVServicer by delegating directly to a
// database.Backend. It is intended for embedded (non-Raft) use where
// all operations are local -- including a barrier-enabled dedicated-store
// database's own encrypting Backend() (see database.BarrierBackend).
// Consistency and write mode parameters are accepted for interface
// compatibility but are ignored because there is no Raft layer to
// coordinate with.
type BackendKVService struct {
	backend database.Backend

	// name identifies the database this service is scoped to, used only to
	// annotate a BarrierSealedError when the backend fails closed because its
	// barrier is sealed. Empty for callers that do not care (e.g. the
	// embedded SQL connector), which do not need error attribution.
	name string

	// dropCheck, when non-nil, is run by every mutating method before it
	// delegates to backend, so a handle resolved before a
	// database.Manager.Drop began answers database.DroppingError. It is a
	// check before the write, not a guard inside it: this backend is a
	// dedicated local store, not a Raft group, so there is no command for a
	// guard to ride on. That is enough here because the drop closes and
	// removes the whole store -- a write that passes the check just before
	// the drop has no keyspace to survive in. nil for a BackendKVService with
	// nothing to check (NewBackendKVService, used by the embedded SDK
	// connector's single-database, no-manager composition).
	dropCheck func() error

	// sqlDataCheck, when non-nil, is run before a key that holds SQL data is
	// stored, and its error refuses the write. The backend has no host to ask,
	// and its data directory's format record is the node's, so the check is
	// the node's own (sqlKeyWriteAllowed). nil for a BackendKVService outside
	// a node, whose store no activation ledger describes.
	sqlDataCheck func() error
}

// NewBackendKVService creates a new BackendKVService wrapping the given
// database.Backend instance.
func NewBackendKVService(backend database.Backend) *BackendKVService {
	return &BackendKVService{backend: backend}
}

// NewNamedBackendKVService creates a new BackendKVService wrapping the given
// database.Backend instance, identified by name for error attribution. Use
// this constructor when the backend may be barrier-wrapped (see
// database.NewBarrierBackend) so a sealed-barrier failure surfaces as a
// service.BarrierSealedError naming the database instead of the bare
// database.SealedError, letting transports map it to their standard
// sealed-barrier status instead of a generic internal error.
//
// checks holds up to two functions, either of which may be nil or left out;
// it is variadic so that a caller with neither passes none. The first is the
// drop check, re-run by every mutating method at call time -- see the
// dropCheck field. The second is the node's check for SQL data, run before a
// SQL key is stored -- see the sqlDataCheck field.
func NewNamedBackendKVService(name string, backend database.Backend, checks ...func() error) *BackendKVService {
	s := &BackendKVService{backend: backend, name: name}
	if len(checks) > 0 {
		s.dropCheck = checks[0]
	}
	if len(checks) > 1 {
		s.sqlDataCheck = checks[1]
	}
	return s
}

func init() {
	// A database with a store of its own keeps its keys in the node's data
	// directory, so it asks as a write to the node's own key-value service
	// does.
	sqldatacheck.Register(func(kv any) func() error {
		s, ok := kv.(*KVService)
		if !ok {
			return nil
		}
		return func() error { return dataFeatureRequired(s.host, s.shardID, featuregate.SQLData) }
	})
}

// sqlWriteAllowed is sqlKeyWriteAllowed for a write of key to the backend.
func (s *BackendKVService) sqlWriteAllowed(key string) error {
	if s.sqlDataCheck == nil || !sqlDataSupported || !isSQLDataKey(key) {
		return nil
	}
	return markNotStored(s.sqlDataCheck())
}

// swapStoresNothing reports that the stored value of key differs from
// expected, so a compare-and-swap of it writes nothing. An absent key and an
// empty value read alike, so neither is reported for an empty expected.
func (s *BackendKVService) swapStoresNothing(ctx context.Context, key string, expected []byte) (bool, error) {
	stored, err := s.backend.Get(ctx, []byte(key))
	if err != nil {
		return false, s.translateSealed(err)
	}
	return !bytes.Equal(stored, expected), nil
}

// refuseIfDropping calls the configured dropCheck, if any.
func (s *BackendKVService) refuseIfDropping() error {
	if s.dropCheck == nil {
		return nil
	}
	return s.dropCheck()
}

// refuseWrite runs the checks every mutating method makes before it touches
// the backend. The drop check comes first, so a dropped database answers as
// dropped. Then a write guard other than a drop fence is refused: this backend
// has no command for a guard to ride on (see dropCheck), and writing without it
// would ignore a condition the caller relies on.
func (s *BackendKVService) refuseWrite(ctx context.Context) error {
	if err := s.refuseIfDropping(); err != nil {
		return err
	}
	return refuseUnenforceableGuard(ctx, "this database's store cannot enforce a write guard")
}

// translateSealed maps a database.SealedError (returned by a barrier-wrapped
// Backend -- see database.BarrierBackend -- when its barrier is sealed) into
// a BarrierSealedError, the typed error every transport already maps to its
// standard sealed-barrier status (HTTP 503 / gRPC Unavailable). Any other
// error, including nil, is returned unchanged.
func (s *BackendKVService) translateSealed(err error) error {
	var sealed *database.SealedError
	if errors.As(err, &sealed) {
		return &BarrierSealedError{Database: s.name}
	}
	return err
}

// refuseReserved refuses a key inside the verifiable log's reserved keyspace
// (vlog.IsTableKey). A database's logs live in its tenant's Raft group, never
// in its own backend, so the keyspace stays reserved there: a kv write would
// plant a record the log service never wrote, and a kv read or scan must not
// surface one.
func refuseReserved(key []byte) error {
	if vlog.IsTableKey(key) {
		return &ReservedKeyError{Key: string(key)}
	}
	return nil
}

// withoutReserved drops every reserved verifiable-log key from keys.
func withoutReserved(keys []string) []string {
	out := keys[:0]
	for _, k := range keys {
		if !vlog.IsTableKey([]byte(k)) {
			out = append(out, k)
		}
	}
	return out
}

// reservedRanges are the half-open key ranges vlog.IsTableKey reserves.
var reservedRanges = [][2][]byte{
	{[]byte(vlog.TablePrefix), prefixUpperBound([]byte(vlog.TablePrefix))},
	{[]byte(vlog.LogTablePrefix), prefixUpperBound([]byte(vlog.LogTablePrefix))},
}

// prefixUpperBound returns the smallest key greater than every key with
// prefix p (nil when no such key exists).
func prefixUpperBound(p []byte) []byte {
	end := append([]byte(nil), p...)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] < 0xff {
			end[i]++
			return end[:i+1]
		}
	}
	return nil
}

// refuseReservedRange refuses a delete range [start, end) (an empty end is
// unbounded) that overlaps a reserved verifiable-log range.
func refuseReservedRange(start, end []byte) error {
	for _, r := range reservedRanges {
		startsBeforeRangeEnd := r[1] == nil || bytes.Compare(start, r[1]) < 0
		endsAfterRangeStart := len(end) == 0 || bytes.Compare(end, r[0]) > 0
		if startsBeforeRangeEnd && endsAfterRangeStart {
			return &ReservedKeyError{Key: string(r[0]), Range: true}
		}
	}
	return nil
}

// Put stores a key-value pair via the underlying backend.
func (s *BackendKVService) Put(ctx context.Context, key string, value []byte) error {
	if err := s.refuseWrite(ctx); err != nil {
		return err
	}
	if err := refuseReserved([]byte(key)); err != nil {
		return err
	}
	if err := s.sqlWriteAllowed(key); err != nil {
		return err
	}
	return s.translateSealed(s.backend.Put(ctx, []byte(key), value))
}

// PutIfAbsent stores value under key only when the key is absent.
//
// The guarantee belongs to the backend, so this asserts for the capability and
// refuses when it is missing rather than emulating it with a Get followed by a
// Put. That emulation is the precise failure this operation exists to prevent:
// two callers can both observe "absent" in the window between the two calls and
// both write, so a single-use credential is issued twice.
//
// A backend that cannot do this is not broken — a RemoteBackend, for instance,
// would need the operation added to its wire protocol first — so the refusal
// names the limitation instead of failing obscurely.
func (s *BackendKVService) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	if err := s.refuseWrite(ctx); err != nil {
		return false, err
	}
	if err := refuseReserved([]byte(key)); err != nil {
		return false, err
	}
	atomicBackend, ok := s.backend.(database.AtomicBackend)
	if !ok {
		// Marked: the capability was refused up front, so the write is
		// provably not stored. The wrapping keeps
		// errors.Is(err, kvstore.ErrAtomicWriteUnsupported) true.
		return false, markNotStored(kvstore.ErrAtomicWriteUnsupported)
	}
	if err := s.sqlWriteAllowed(key); err != nil {
		return false, err
	}
	stored, err := atomicBackend.PutIfAbsent(ctx, []byte(key), value)
	if err != nil {
		return false, s.translateSealed(err)
	}
	return stored, nil
}

// CompareAndDelete removes key only when its stored value still equals
// expected, delegating to the backend's own guarded delete. A backend without
// one refuses with kvstore.ErrAtomicWriteUnsupported rather than degrading
// to a read-then-delete, which is the window the operation exists to close.
func (s *BackendKVService) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	if err := s.refuseWrite(ctx); err != nil {
		return false, err
	}
	if err := refuseReserved([]byte(key)); err != nil {
		return false, err
	}
	atomicBackend, ok := s.backend.(database.AtomicBackend)
	if !ok {
		// Marked: the capability was refused up front, so the write is
		// provably not stored. The wrapping keeps
		// errors.Is(err, kvstore.ErrAtomicWriteUnsupported) true.
		return false, markNotStored(kvstore.ErrAtomicWriteUnsupported)
	}
	deleted, err := atomicBackend.CompareAndDelete(ctx, []byte(key), expected)
	if err != nil {
		return false, s.translateSealed(err)
	}
	return deleted, nil
}

// CompareAndSwap replaces key's value with next only when its stored value
// still equals expected. A backend that cannot honour it is refused rather
// than degraded to a read-then-write, which would deliver the exact race the
// capability exists to eliminate while reporting success.
func (s *BackendKVService) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	if err := s.refuseWrite(ctx); err != nil {
		return false, err
	}
	if err := refuseReserved([]byte(key)); err != nil {
		return false, err
	}
	atomicBackend, ok := s.backend.(database.AtomicBackend)
	if !ok {
		// Marked: the capability was refused up front, so the write is
		// provably not stored. The wrapping keeps
		// errors.Is(err, kvstore.ErrAtomicWriteUnsupported) true.
		return false, markNotStored(kvstore.ErrAtomicWriteUnsupported)
	}
	if s.sqlDataCheck != nil && sqlDataSupported && isSQLDataKey(key) {
		// A swap that finds another value holds no SQL data and asks nothing.
		if nothing, err := s.swapStoresNothing(ctx, key, expected); err != nil || nothing {
			return false, err
		}
	}
	if err := s.sqlWriteAllowed(key); err != nil {
		return false, err
	}
	swapped, err := atomicBackend.CompareAndSwap(ctx, []byte(key), expected, next)
	if err != nil {
		return false, s.translateSealed(err)
	}
	return swapped, nil
}

// Get retrieves a value by key. Returns KeyNotFoundError when the key
// does not exist.
func (s *BackendKVService) Get(ctx context.Context, key string) ([]byte, error) {
	if err := refuseReserved([]byte(key)); err != nil {
		return nil, err
	}
	v, err := s.backend.Get(ctx, []byte(key))
	if err != nil {
		return nil, s.translateSealed(err)
	}
	if v == nil {
		return nil, &KeyNotFoundError{Key: key}
	}
	return v, nil
}

// Delete removes a key via the underlying backend.
func (s *BackendKVService) Delete(ctx context.Context, key string) error {
	if err := s.refuseWrite(ctx); err != nil {
		return err
	}
	if err := refuseReserved([]byte(key)); err != nil {
		return err
	}
	return s.translateSealed(s.backend.Delete(ctx, []byte(key)))
}

func (s *BackendKVService) DeleteRange(ctx context.Context, start, end []byte) error {
	if err := s.refuseWrite(ctx); err != nil {
		return err
	}
	if err := refuseReservedRange(start, end); err != nil {
		return err
	}
	return s.translateSealed(s.backend.DeleteRange(ctx, start, end))
}

// List returns sorted keys matching the given prefix.
func (s *BackendKVService) List(ctx context.Context, prefix string) ([]string, error) {
	keys, err := s.backend.List(ctx, prefix)
	if err != nil {
		return nil, s.translateSealed(err)
	}
	filtered := withoutReserved(FilterInternalKeys(keys, prefix))
	sort.Strings(filtered)
	return filtered, nil
}

// ListAll returns sorted keys matching the given prefix WITHOUT the
// internal-key discovery guard. See KVServicer.ListAll for why it exists and
// who may call it.
func (s *BackendKVService) ListAll(ctx context.Context, prefix string) ([]string, error) {
	keys, err := s.backend.List(ctx, prefix)
	if err != nil {
		return nil, s.translateSealed(err)
	}
	keys = withoutReserved(keys)
	sort.Strings(keys)
	return keys, nil
}

// Scan returns all key-value pairs matching the given prefix.
func (s *BackendKVService) Scan(ctx context.Context, prefix string) (map[string][]byte, error) {
	keys, err := s.List(ctx, prefix)
	if err != nil {
		return nil, err
	}
	result := make(map[string][]byte, len(keys))
	for _, k := range keys {
		v, err := s.backend.Get(ctx, []byte(k))
		if err != nil {
			return nil, s.translateSealed(err)
		}
		if v != nil {
			result[k] = v
		}
	}
	return FilterInternalMap(result, prefix), nil
}

// GetStale delegates to Get. There is no Raft layer so all reads are local.
func (s *BackendKVService) GetStale(ctx context.Context, key string) ([]byte, error) {
	return s.Get(ctx, key)
}

// ListStale delegates to List. There is no Raft layer so all reads are local.
func (s *BackendKVService) ListStale(ctx context.Context, prefix string) ([]string, error) {
	return s.List(ctx, prefix)
}

// ScanStale delegates to Scan. There is no Raft layer so all reads are local.
func (s *BackendKVService) ScanStale(ctx context.Context, prefix string) (map[string][]byte, error) {
	return s.Scan(ctx, prefix)
}

// PutWithMode delegates to Put. The write mode is ignored because there
// is no Raft layer to coordinate with.
func (s *BackendKVService) PutWithMode(ctx context.Context, key string, value []byte, _ writemode.Mode) error {
	return s.Put(ctx, key, value)
}

// DeleteWithMode delegates to Delete. The write mode is ignored.
func (s *BackendKVService) DeleteWithMode(ctx context.Context, key string, _ writemode.Mode) error {
	return s.Delete(ctx, key)
}

// GetWithConsistency delegates to Get. Consistency is ignored.
func (s *BackendKVService) GetWithConsistency(ctx context.Context, key string, _ consistency.ReadOptions) ([]byte, error) {
	return s.Get(ctx, key)
}

// ListWithConsistency delegates to List. Consistency is ignored.
func (s *BackendKVService) ListWithConsistency(ctx context.Context, prefix string, _ consistency.ReadOptions) ([]string, error) {
	return s.List(ctx, prefix)
}

// ScanWithConsistency delegates to Scan. Consistency is ignored.
func (s *BackendKVService) ScanWithConsistency(ctx context.Context, prefix string, _ consistency.ReadOptions) (map[string][]byte, error) {
	return s.Scan(ctx, prefix)
}

// ExistsWithConsistency checks whether a key exists. Consistency is ignored.
func (s *BackendKVService) ExistsWithConsistency(ctx context.Context, key string, _ consistency.ReadOptions) (bool, error) {
	if err := refuseReserved([]byte(key)); err != nil {
		return false, err
	}
	v, err := s.backend.Get(ctx, []byte(key))
	if err != nil {
		return false, s.translateSealed(err)
	}
	return v != nil, nil
}

// PutEntity stores a typed entity. The entity key is constructed as
// "{entityType}/{id}" and stored via Put.
func (s *BackendKVService) PutEntity(ctx context.Context, req *PutEntityRequest) (*PutEntityResponse, error) {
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

// GetEntity retrieves a typed entity. Returns KeyNotFoundError when the
// entity does not exist.
func (s *BackendKVService) GetEntity(ctx context.Context, req *GetEntityRequest) (*GetEntityResponse, error) {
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

// DeleteEntity removes a typed entity.
func (s *BackendKVService) DeleteEntity(ctx context.Context, req *DeleteEntityRequest) (*DeleteEntityResponse, error) {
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
func (s *BackendKVService) ListEntities(ctx context.Context, req *ListEntitiesRequest) (*ListEntitiesResponse, error) {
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

	// Strip the entity type prefix from returned keys.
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
	if len(remaining) > pageSize {
		page = remaining[:pageSize]
		nextPageToken = strconv.Itoa(startIdx + pageSize)
	} else {
		page = remaining
	}

	return &ListEntitiesResponse{
		Keys:          page,
		NextPageToken: nextPageToken,
		TotalCount:    totalCount,
	}, nil
}
