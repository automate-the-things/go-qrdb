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

package sdk

import (
	"context"
	"errors"
	"sort"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// NilKVClientError is returned by NewKVStoreAdapter when the KV client is nil.
type NilKVClientError struct{}

// Error returns a human-readable description.
func (e *NilKVClientError) Error() string {
	return "sdk: kvstore adapter requires a non-nil transport.KVClient"
}

// NilIndexClientError is returned by NewKVStoreAdapter when the index client
// is nil.
type NilIndexClientError struct{}

// Error returns a human-readable description.
func (e *NilIndexClientError) Error() string {
	return "sdk: kvstore adapter requires a non-nil transport.IndexClient"
}

// NewKVStoreAdapter returns a kvstore.KVStore backed by the given transport
// clients, enabling DAOs to operate transparently over any transport
// (REST, gRPC, QUIC, MCP, Unix, embedded). KV operations delegate to kv and
// secondary-index operations delegate to index. Use Client.KVStore() when
// both clients come from the same connected Client; this constructor serves
// callers that compose the clients themselves. It returns a typed error
// (NilKVClientError or NilIndexClientError) when either dependency is nil.
func NewKVStoreAdapter(kv transport.KVClient, index transport.IndexClient) (KVStore, error) {
	if kv == nil {
		return nil, &NilKVClientError{}
	}
	if index == nil {
		return nil, &NilIndexClientError{}
	}
	return &kvStoreAdapter{kv: kv, index: index}, nil
}

// tenantStoreSealedError is a refusal in which the server named the caller's
// tenant as sealed. It matches ErrTenantStoreSealed, which the embedded store
// answers for the same tenant, and holds the transport's error: its text is
// that error's, and errors.As reaches the *transport.RequestError.
type tenantStoreSealedError struct{ err error }

// Error returns the text of the transport's error.
func (e *tenantStoreSealedError) Error() string { return e.err.Error() }

// Unwrap returns the sentinel and the transport's error.
func (e *tenantStoreSealedError) Unwrap() []error {
	return []error{ErrTenantStoreSealed, e.err}
}

// storeError returns err as the store answers it: a refusal that names the
// caller's tenant as sealed matches ErrTenantStoreSealed, and any other error,
// a node that drains among them, is returned unchanged.
func storeError(err error) error {
	if !transport.IsTenantSealed(err) {
		return err
	}
	return &tenantStoreSealedError{err: err}
}

// translateIndexCapabilityError maps a wire-level capability refusal
// (the server's statemachine has no index subsystem at all -- "memory",
// "disk" and the other storage-generic raft.sm_types -- reported as HTTP
// 501 / gRPC Unimplemented and decoded into *transport.CapabilityUnsupportedError)
// to kvstore.ErrIndexUnsupported, the one sentinel pkg/dao probes for.
//
// Without this translation, the error reaching dao.New unchanged failed
// errors.Is(err, kvstore.ErrIndexUnsupported): construction aborted instead
// of degrading to full scans, which is the exact failure mode the
// capability probe exists to avoid. Any other error (a transient failure,
// a malformed request) passes through storeError, since only this ONE
// condition is a capability statement.
func translateIndexCapabilityError(err error) error {
	var capErr *transport.CapabilityUnsupportedError
	if errors.As(err, &capErr) {
		return kvstore.ErrIndexUnsupported
	}
	return storeError(err)
}

// kvStoreAdapter bridges the SDK transport layer to the kvstore.KVStore
// interface, enabling DAOs to operate transparently over any transport
// (REST, gRPC, MCP, Unix, embedded).
type kvStoreAdapter struct {
	kv    transport.KVClient
	index transport.IndexClient
}

// Compile-time interface assertions. kvStoreAdapter satisfies
// kvstore.AtomicKVStore unconditionally -- see PutIfAbsent below for why
// that is correct even though not every transport.KVClient carries the
// capability it forwards to.
var _ kvstore.KVStore = (*kvStoreAdapter)(nil)
var _ kvstore.AtomicKVStore = (*kvStoreAdapter)(nil)
var _ kvstore.MultiGuardedBatchKVStore = (*kvStoreAdapter)(nil)
var _ kvstore.GuardedBatchReporter = (*kvStoreAdapter)(nil)

// HasGuardedBatch reports whether the transport behind the adapter runs
// a guarded batch as one transaction: the adapter offers the batch by
// type, and PutAllIfAllUnchanged refuses it when the transport is not a
// transport.TransactionClient. Having ExecuteTransaction is not the
// capability: a transport that also implements
// transport.TransactionServiceReporter (an embedded transport built without
// a transaction service) has the batch only when it reports true.
func (a *kvStoreAdapter) HasGuardedBatch() bool {
	if _, ok := a.kv.(transport.TransactionClient); !ok {
		return false
	}
	if r, ok := a.kv.(transport.TransactionServiceReporter); ok {
		return r.HasTransactionService()
	}
	return true
}

// Put stores a key-value pair by delegating to the transport's KVClient.
func (a *kvStoreAdapter) Put(ctx context.Context, key string, value []byte) error {
	return storeError(a.kv.Put(ctx, key, value))
}

// Get retrieves a value by key from the transport's KVClient.
// Returns nil, nil when the key does not exist.
//
// The translation is the point of this method rather than an aside. The two
// sides spell absence differently — kvstore.KVStore documents (nil, nil), the
// transports return *transport.KeyNotFoundError — and this adapter is the seam
// between them, so it is where the difference has to be resolved. Delegating
// verbatim, as it did, let a transport error escape through an interface whose
// contract says absence is not an error at all, and left every caller to
// recognise a transport type it should never have had to see (go-qrdb#58).
func (a *kvStoreAdapter) Get(ctx context.Context, key string) ([]byte, error) {
	value, err := a.kv.Get(ctx, key)
	if err != nil {
		var notFound *transport.KeyNotFoundError
		if errors.As(err, &notFound) {
			return nil, nil
		}
		return nil, storeError(err)
	}
	return value, nil
}

// Delete removes a key by delegating to the transport's KVClient.
func (a *kvStoreAdapter) Delete(ctx context.Context, key string) error {
	return storeError(a.kv.Delete(ctx, key))
}

// PutIfAbsent stores value under key only when key is absent, delegating to
// the transport's GuardedKVClient capability.
//
// Every production transport (REST, gRPC, QUIC, Unix, MCP, embedded)
// implements transport.GuardedKVClient today, so this reaches a real
// server-evaluated conditional write in practice. The type assertion exists
// for the transport that does not -- a future or a caller-supplied
// transport.KVClient this adapter did not originate -- and its failure
// returns kvstore.ErrAtomicWriteUnsupported rather than a panic.
//
// This is why kvStoreAdapter satisfies kvstore.AtomicKVStore
// UNCONDITIONALLY: the Go interface is about having the three METHODS, and
// kvstore.AtomicKVStore's own doc is explicit that a store which "has the
// method but not the capability" reports ErrAtomicWriteUnsupported from the
// call rather than refusing the type assertion -- pkg/dao.GenericDAO's
// SaveIfAbsent already reads that error as the identical refusal
// *AtomicWriteUnsupportedError gives when the assertion itself fails (go-qrdb#589).
func (a *kvStoreAdapter) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	guarded, ok := a.kv.(transport.GuardedKVClient)
	if !ok {
		return false, kvstore.ErrAtomicWriteUnsupported
	}
	applied, err := guarded.PutIfAbsent(ctx, key, value)
	return applied, storeError(err)
}

// CompareAndDelete removes key only when its stored value still equals
// expected, delegating to the transport's GuardedKVClient capability. See
// PutIfAbsent for why the capability check cannot fail in practice and what
// it reports when it does.
func (a *kvStoreAdapter) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	guarded, ok := a.kv.(transport.GuardedKVClient)
	if !ok {
		return false, kvstore.ErrAtomicWriteUnsupported
	}
	applied, err := guarded.CompareAndDelete(ctx, key, expected)
	return applied, storeError(err)
}

// CompareAndSwap replaces key's value with next only when its stored value
// still equals expected, delegating to the transport's GuardedKVClient
// capability. See PutIfAbsent for why the capability check cannot fail in
// practice and what it reports when it does.
func (a *kvStoreAdapter) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	guarded, ok := a.kv.(transport.GuardedKVClient)
	if !ok {
		return false, kvstore.ErrAtomicWriteUnsupported
	}
	applied, err := guarded.CompareAndSwap(ctx, key, expected, next)
	return applied, storeError(err)
}

// PutAllIfUnchanged applies every write atomically, and only while guardKey
// still holds guardValue: PutAllIfAllUnchanged with a single guard. See
// PutAllIfAllUnchanged for the capability this delegates to.
func (a *kvStoreAdapter) PutAllIfUnchanged(ctx context.Context, guardKey string, guardValue []byte, writes []kvstore.KV) (bool, error) {
	return a.PutAllIfAllUnchanged(ctx, []kvstore.Guard{{Key: guardKey, Value: guardValue}}, writes)
}

// PutAllIfAllUnchanged applies every write atomically, and only while EVERY
// guard's key still holds its expected value (go-qrdb#589), by delegating
// to the transport's TransactionClient capability -- the SAME
// ExecuteTransaction RPC every production transport (REST, gRPC, QUIC,
// Unix, MCP, embedded) already carries, translating guards into compares
// and writes into ops exactly as pkg/server/lifecycle.ExecuteGuardedBatch
// does on the node side of the same wire contract (guardCompares: a nil
// Guard.Value becomes a version-equals-zero compare, a non-nil one becomes
// an exists compare plus a value compare). Reusing ExecuteTransaction
// instead of adding a second, parallel wire verb that would carry the
// identical guarantee under a different name is deliberate: the RPC is
// already one atomic Raft/MVCC transaction end to end on every transport, so
// a dedicated PutAllIfAllUnchanged opcode would duplicate it rather than
// reach somewhere it cannot.
//
// A KV with Delete set becomes an OpDelete; otherwise an OpPut -- so a batch
// can remove one key and write others in the same atomic step a move/rename
// needs. See PutIfAbsent for why the capability type-assertion cannot fail
// in practice and what it reports when it does.
//
// The capability is HasGuardedBatch's, checked before anything is sent: an
// embedded transport built without a transaction service has
// ExecuteTransaction but not the batch, and is refused here with
// kvstore.ErrAtomicWriteUnsupported (which pkg/dao reports as
// *AtomicBatchUnsupportedError) instead of with the transport's own
// missing-service error. A remote transport cannot know before it asks: a
// capability refusal from ExecuteTransaction (a node whose /tx answers 501,
// say) is returned as *kvstore.GuardedBatchUnsupportedError wrapping it.
func (a *kvStoreAdapter) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	tx, ok := a.kv.(transport.TransactionClient)
	if !ok || !a.HasGuardedBatch() {
		return false, kvstore.ErrAtomicWriteUnsupported
	}

	// No state machine can store an empty key, and ExecuteTransaction's
	// server side refuses one the same way (service.InvalidKeyError,
	// wrapped in service.EncodeRequestError) -- but only AFTER a full
	// round trip over a network transport, and REST/gRPC/QUIC/Unix/MCP all
	// lose that error's specific Go type crossing the wire, leaving a
	// caller with a generic failure. An embedded, same-process caller
	// never crosses a wire and keeps the real type. Checking here, before
	// the RPC is even issued, gives every transport the identical typed
	// refusal with no round trip, matching what embedded already has.
	for i, g := range guards {
		if g.Key == "" {
			return false, &kvstore.EmptyKeyError{Field: "guard", Index: i}
		}
	}
	for i, w := range writes {
		if w.Key == "" {
			return false, &kvstore.EmptyKeyError{Field: "write", Index: i}
		}
	}

	compares := make([]transport.Compare, 0, len(guards)*2)
	for _, g := range guards {
		if g.Value == nil {
			compares = append(compares, transport.Compare{
				Key:     []byte(g.Key),
				Target:  transport.CompareVersion,
				Result:  transport.CompareEqual,
				Version: 0,
			})
			continue
		}
		compares = append(compares,
			transport.Compare{
				Key:     []byte(g.Key),
				Target:  transport.CompareVersion,
				Result:  transport.CompareGreater,
				Version: 0,
			},
			transport.Compare{
				Key:    []byte(g.Key),
				Target: transport.CompareValue,
				Result: transport.CompareEqual,
				Value:  g.Value,
			},
		)
	}

	ops := make([]transport.Op, len(writes))
	for i, w := range writes {
		if w.Delete {
			ops[i] = transport.Op{Type: transport.OpDelete, Key: []byte(w.Key)}
			continue
		}
		ops[i] = transport.Op{Type: transport.OpPut, Key: []byte(w.Key), Value: w.Value}
	}

	resp, err := tx.ExecuteTransaction(ctx, &transport.TransactionRequest{Compares: compares, SuccessOps: ops})
	if err != nil {
		// A capability refusal (a remote node without a transaction service:
		// REST answering 501, an MCP server without the qrdb_tx_execute tool;
		// or a transport that cannot carry the batch's keys or values)
		// wrote nothing and says the batch cannot run here: report it as
		// kvstore.GuardedBatchUnsupportedError, which pkg/dao turns into
		// *AtomicBatchUnsupportedError, keeping the refusal as its cause.
		var unsupported *transport.CapabilityUnsupportedError
		if errors.As(err, &unsupported) {
			return false, &kvstore.GuardedBatchUnsupportedError{Err: err}
		}
		return false, storeError(err)
	}
	return resp.Succeeded, nil
}

// Scan iterates over key-value pairs with the given prefix, invoking fn
// for each entry. The transport Scan returns the full map; this adapter
// iterates it and stops early if fn returns a non-nil error.
func (a *kvStoreAdapter) Scan(ctx context.Context, prefix string, fn func(key string, value []byte) error) error {
	entries, err := a.kv.Scan(ctx, prefix)
	if err != nil {
		return storeError(err)
	}

	// entries is a map: Go randomizes map iteration order per iteration by
	// design, so two Scan calls over the identical data would otherwise
	// deliver it to fn in two different orders. A caller that scans
	// repeatedly to page through a prefix (pkg/dao.GenericDAO.Page's
	// default, no-SortField path issues one Scan per page) relies on a
	// STABLE enumeration order across those calls for its offset to mean
	// anything; without it, an entity can be skipped on one page and
	// repeated on another. Sorting by key makes the order deterministic
	// and matches what every Pebble-backed Scan already returns natively.
	keys := make([]string, 0, len(entries))
	for key := range entries {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	for _, key := range keys {
		if err := fn(key, entries[key]); err != nil {
			return err
		}
	}
	return nil
}

// List returns all keys matching the given prefix from the transport's KVClient.
func (a *kvStoreAdapter) List(ctx context.Context, prefix string) ([]string, error) {
	keys, err := a.kv.List(ctx, prefix)
	return keys, storeError(err)
}

// Exists checks whether a key exists by delegating to the transport's KVClient.
func (a *kvStoreAdapter) Exists(ctx context.Context, key string) (bool, error) {
	exists, err := a.kv.Exists(ctx, key)
	return exists, storeError(err)
}

// RegisterEntityIndexes creates a secondary index for each provided
// EntityIndex definition, under the definition's resolved name. Registration
// is idempotent at the server level.
//
// A compound definition is REFUSED with kvstore.ErrIndexUnsupported:
// transport.IndexClient has no compound creation verb, and the compound query
// methods below cannot serve one either. Previously this composed
// entityType + "." + ei.FieldName for a compound definition, where FieldName
// is empty — creating a garbage index named "{entityType}." while telling the
// caller its compound index existed.
func (a *kvStoreAdapter) RegisterEntityIndexes(entityType string, indexes []kvstore.EntityIndex) error {
	ctx := context.Background()
	for _, ei := range indexes {
		if ei.IsCompound() {
			return kvstore.ErrIndexUnsupported
		}
		// A case-INSENSITIVE definition used to be refused here:
		// transport.IndexConfig carried no case-sensitivity flag, so the
		// server created the index case-sensitive while this adapter reported
		// success -- a lookup for "Alpha" over a stored "alpha" coming back
		// empty with a nil error. #34 added the flag to transport.IndexConfig
		// and to every protocol underneath it, so the refusal is gone.
		//
		// The polarity is inverted here on purpose: transport.IndexConfig
		// marks the POSITIVE claim (CaseInsensitive) while kvstore.EntityIndex
		// names the default (CaseSensitive).
		//
		// The index is scoped to the keys of this entity type, as the service
		// store scopes it (pkg/server/lifecycle/kv_adapter.go): the server
		// maintains an index over engine.IndexNamespace(name) followed by the
		// key prefix sent here, so the absolute prefix the store declares
		// ("{entityType}/" unless the caller supplied one) is sent RELATIVE
		// to the name's namespace. Without it the server indexes every key of
		// the database and a unique index refuses a value another entity
		// type holds (#1649). A name whose namespace the keys do not live
		// under is refused: the index would cover a keyspace no write of
		// this entity type reaches and answer every query empty.
		name := ei.ResolvedName(entityType)
		absolute := ei.ResolvedPrefix(entityType)
		ns := engine.IndexNamespace(name)
		if !strings.HasPrefix(absolute, ns) {
			return kvstore.ErrIndexUnsupported
		}
		cfg := transport.IndexConfig{
			Unique:          ei.Unique,
			Sparse:          ei.Sparse,
			CaseInsensitive: !ei.CaseSensitive,
			Numeric:         ei.Numeric,
			KeyPrefix:       absolute[len(ns):],
		}
		if err := a.index.IndexCreate(ctx, name, ei.JSONFieldName, cfg); err != nil {
			return translateIndexCapabilityError(err)
		}
	}
	return nil
}

// QueryIndex performs an exact-match query on the named index and returns
// the matching entity keys as byte slices. The string value is passed as
// the query term and the resulting string keys are converted to []byte.
func (a *kvStoreAdapter) QueryIndex(ctx context.Context, indexName string, value []byte) ([][]byte, error) {
	resp, err := a.index.IndexQuery(ctx, indexName, string(value))
	if err != nil {
		return nil, translateIndexCapabilityError(err)
	}
	keys := make([][]byte, len(resp.Keys))
	for i, k := range resp.Keys {
		keys[i] = []byte(k)
	}
	return keys, nil
}

// ScanIndex performs a range scan on the named index for values in the
// half-open interval [start, end). Returns a map of field values to the
// entity keys that share that value.
//
// A nil start or end is an OPEN bound on that side and is threaded through the
// transport as a nil *string, so a one-sided range (the planner leaves one
// side nil for Team >= "beta") returns its matches instead of an empty result
// (go-qrdb#36, which removed the earlier refusal here).
func (a *kvStoreAdapter) ScanIndex(ctx context.Context, indexName string, start, end []byte) (map[string][][]byte, error) {
	resp, err := a.index.IndexScan(ctx, indexName, transport.OptionalString(start), transport.OptionalString(end))
	if err != nil {
		return nil, translateIndexCapabilityError(err)
	}
	result := make(map[string][][]byte, len(resp.Entries))
	for _, entry := range resp.Entries {
		keys := make([][]byte, len(entry.Keys))
		for i, k := range entry.Keys {
			keys[i] = []byte(k)
		}
		result[entry.Value] = keys
	}
	return result, nil
}

// QueryCompoundIndex refuses with kvstore.ErrIndexUnsupported:
// transport.IndexClient exposes no compound index operations, so this adapter
// can neither create nor query one.
//
// It previously returned (nil, nil), which a DAO could not tell apart from a
// compound index with no matches — so a compound query over any transport
// answered "no records" with no error. The typed refusal lets pkg/dao plan a
// full scan instead.
func (a *kvStoreAdapter) QueryCompoundIndex(_ context.Context, _ string, _ [][]byte) ([][]byte, error) {
	return nil, kvstore.ErrIndexUnsupported
}

// ScanCompoundIndex refuses; see QueryCompoundIndex.
func (a *kvStoreAdapter) ScanCompoundIndex(_ context.Context, _ string, _ [][]byte, _, _ []byte) (map[string][][]byte, error) {
	return nil, kvstore.ErrIndexUnsupported
}
