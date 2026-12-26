// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package kvstore

import (
	"errors"
	"strconv"
)

// ErrIndexUnsupported is returned by RegisterEntityIndexes, QueryIndex,
// ScanIndex, QueryCompoundIndex and ScanCompoundIndex on a store that cannot
// maintain secondary indexes.
//
// It exists because the alternative — returning (nil, nil) — is the worst
// answer a query can give. An empty result with a nil error is
// indistinguishable from "the index is maintained and nothing matched", so a
// caller reading its own work queue concludes there is no work, forever, and
// no failure counter anywhere moves. Every store that cannot index MUST
// return this instead, and a caller that receives it either falls back to a
// full scan or fails closed. Silence is not an option the contract offers.
//
// Callers test it with errors.Is, never by string:
//
//	if errors.Is(err, kvstore.ErrIndexUnsupported) { ... }
//
// A DAO built over such a store still answers correctly: pkg/dao probes the
// capability at construction and plans full scans instead of index lookups,
// so query results are right and only the access path is slower.
var ErrIndexUnsupported = errors.New("kvstore: store does not maintain secondary indexes")

// ErrAtomicWriteUnsupported is returned by PutIfAbsent when the store cannot
// perform a write whose outcome is defined under concurrency.
//
// A store reports this instead of degrading to Exists-then-Put. The degraded
// form is the exact TOCTOU that AtomicKVStore exists to eliminate, and it
// delivers it silently: the structural type assertion still succeeds, the
// call still returns (true, nil), and two callers racing to claim the same
// single-use token both win. Refusing is recoverable; a false success is not.
//
// It is the ONE marker for the condition across the stack: every layer that
// refuses a guarded write for want of the capability returns it or an error
// matching it. It also matches ErrNotApplied, because a capability refusal
// happens before anything can commit and so proves nothing was written.
var ErrAtomicWriteUnsupported error = atomicWriteUnsupportedError{}

// atomicWriteUnsupportedError is ErrAtomicWriteUnsupported's type. It is a
// comparable value type, so the marker compares equal to itself however it
// is copied.
type atomicWriteUnsupportedError struct{}

// Error returns the marker's message.
func (atomicWriteUnsupportedError) Error() string {
	return "kvstore: store does not support atomic conditional writes"
}

// Is reports ErrNotApplied: a refused capability wrote nothing.
func (atomicWriteUnsupportedError) Is(target error) bool { return target == ErrNotApplied }

// ErrHistoryEraseUnsupported is returned by SwapErasingHistory when the store
// cannot remove a record's earlier revisions together with the write that
// replaces it. The refusal comes before any write, so it also matches
// ErrNotApplied. A caller that must leave no earlier revision behind fails
// with it; falling back to CompareAndSwap would leave them in place and
// report success.
var ErrHistoryEraseUnsupported error = historyEraseUnsupportedError{}

// historyEraseUnsupportedError is ErrHistoryEraseUnsupported's type, a
// comparable value type as atomicWriteUnsupportedError is.
type historyEraseUnsupportedError struct{}

// Error returns the marker's message.
func (historyEraseUnsupportedError) Error() string {
	return "kvstore: store cannot remove a record's earlier revisions"
}

// Is reports ErrNotApplied: a refused capability wrote nothing.
func (historyEraseUnsupportedError) Is(target error) bool { return target == ErrNotApplied }

// ErrInvalidScanBound is the cause carried by an
// index.InvalidNumericBoundError when a range-scan bound cannot be encoded
// into the index's value space.
//
// It is an error rather than an empty range on purpose: an unparseable field
// VALUE means "this entry has no representable value" and is skipped, while
// an unparseable scan BOUND is a malformed query. Reporting one as an
// empty-but-valid result set is exactly the silent-empty answer the index
// contract forbids.
var ErrInvalidScanBound = errors.New("kvstore: scan bound cannot be encoded for this index")

// NilInnerStoreError is returned by NewNamespacedKVStore when the store to
// wrap is nil.
type NilInnerStoreError struct{}

// Error returns a human-readable description.
func (e *NilInnerStoreError) Error() string {
	return "kvstore: namespaced store requires a non-nil inner KVStore"
}

// EmptyNamespaceError is returned by NewNamespacedKVStore when the prefix is
// empty.
//
// An empty prefix is refused rather than accepted as a pass-through wrapper
// because it would hand the caller the entire store root — which is exactly
// the unconfined access the type exists to prevent, delivered silently.
type EmptyNamespaceError struct{}

// Error returns a human-readable description.
func (e *EmptyNamespaceError) Error() string {
	return "kvstore: namespaced store requires a non-empty key prefix"
}

// UnindexableValueError is returned when a write lands under a key prefix
// that a registered index covers, but the value cannot be decoded to extract
// the indexed field.
//
// It refuses the write rather than storing it unindexed. Storing it would
// report a successful write AND successful index maintenance while the record
// stayed invisible to every index query and outside every unique constraint —
// so a duplicate would be accepted and a lookup would answer "no records",
// both with nil errors. That is the fail-open shape this package exists to
// eliminate, and it is reachable in practice: a DAO configured with a binary
// codec (MsgPack, CBOR) writes values this store cannot read.
type UnindexableValueError struct {
	Key       string
	IndexName string
}

// Error returns a human-readable description.
func (e *UnindexableValueError) Error() string {
	return "kvstore: value at " + e.Key + " cannot be decoded to maintain index " +
		e.IndexName + "; this store indexes JSON-encoded values only"
}

// ConflictingIndexError is returned when an index name is re-registered with
// a definition that differs from the one already in effect.
//
// Registration is idempotent for an identical definition. It is NOT a no-op
// for a conflicting one: silently keeping the first would give the second
// caller an index whose sparse, unique or case-sensitivity behaviour is not
// what it asked for, and it would find out as wrong query results rather than
// as an error.
type ConflictingIndexError struct {
	IndexName string
}

// Error returns a human-readable description of the conflict.
func (e *ConflictingIndexError) Error() string {
	return "kvstore: index " + e.IndexName + " is already registered with a different definition"
}

// GuardedBatchUnsupportedError is returned by a MultiGuardedBatchKVStore
// whose TYPE offers guarded batches but whose backing state machine refused
// the transaction as a capability it was not built with — the "memory" and
// "concurrent" state machines, which carry no MVCC/transaction subsystem, are
// the production case. It is a statement about the NODE, not about the
// request: the proposal committed and changed nothing.
//
// It matches ErrAtomicWriteUnsupported under errors.Is, so a caller that
// needs the guarantee fails closed on the one sentinel, and Unwraps to the
// backend's own refusal so its detail is not lost.
type GuardedBatchUnsupportedError struct {
	Err error
}

// Error returns a human-readable description of the refused capability.
func (e *GuardedBatchUnsupportedError) Error() string {
	msg := "kvstore: backing state machine does not support guarded batches"
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

// Unwrap returns the backend's refusal.
func (e *GuardedBatchUnsupportedError) Unwrap() error { return e.Err }

// Is reports the ErrAtomicWriteUnsupported marker, and ErrNotApplied: a
// refused capability wrote nothing.
func (e *GuardedBatchUnsupportedError) Is(target error) bool {
	return target == ErrAtomicWriteUnsupported || target == ErrNotApplied
}

// ErrNotApplied marks a conditional-write error that PROVES nothing was
// written: the request was refused before it could commit — no leader to
// propose it, a state machine without the capability, no transaction plane
// at all. A caller holding an "outcome unknown" error must reconcile by
// reading back; a caller holding this one need not, and should not wait for
// a write that cannot appear.
//
// It is the kvstore-level twin of service.ErrNotStored, for callers that
// cannot import the service layer. An unmarked error means the outcome is
// unknown; the marker is opt-in and claimed only where it is proven.
var ErrNotApplied = errors.New("kvstore: conditional write proven not applied")

// NotAppliedError marks Err as proving nothing was written; see
// ErrNotApplied. It matches ErrNotApplied under errors.Is and unwraps to Err,
// so the cause stays classifiable.
type NotAppliedError struct {
	Err error
}

// Error returns the cause's message unchanged: the marker is a fact about
// the error, not something to read in a log line.
func (e *NotAppliedError) Error() string {
	if e.Err == nil {
		return ErrNotApplied.Error()
	}
	return e.Err.Error()
}

// Unwrap returns the marked cause.
func (e *NotAppliedError) Unwrap() error { return e.Err }

// Is reports the ErrNotApplied marker.
func (e *NotAppliedError) Is(target error) bool { return target == ErrNotApplied }

// SealedError is returned when the KV store is sealed and cannot
// process requests.
type SealedError struct{}

// Error returns a human-readable description indicating the store is sealed.
func (e *SealedError) Error() string {
	return "kv store is sealed"
}

// PutError wraps a put operation error with the target key.
type PutError struct {
	Key string
	Err error
}

// Error returns a human-readable description of the put failure.
func (e *PutError) Error() string {
	return "kvstore put " + e.Key + ": " + e.Err.Error()
}

// Unwrap returns the underlying error for use with errors.Is and errors.As.
func (e *PutError) Unwrap() error {
	return e.Err
}

// GetError wraps a get operation error with the target key.
type GetError struct {
	Key string
	Err error
}

// Error returns a human-readable description of the get failure.
func (e *GetError) Error() string {
	return "kvstore get " + e.Key + ": " + e.Err.Error()
}

// Unwrap returns the underlying error for use with errors.Is and errors.As.
func (e *GetError) Unwrap() error {
	return e.Err
}

// DeleteError wraps a delete operation error with the target key.
type DeleteError struct {
	Key string
	Err error
}

// Error returns a human-readable description of the delete failure.
func (e *DeleteError) Error() string {
	return "kvstore delete " + e.Key + ": " + e.Err.Error()
}

// Unwrap returns the underlying error for use with errors.Is and errors.As.
func (e *DeleteError) Unwrap() error {
	return e.Err
}

// ScanError wraps a scan operation error with the prefix.
type ScanError struct {
	Prefix string
	Err    error
}

// Error returns a human-readable description of the scan failure.
func (e *ScanError) Error() string {
	return "kvstore scan " + e.Prefix + ": " + e.Err.Error()
}

// Unwrap returns the underlying error for use with errors.Is and errors.As.
func (e *ScanError) Unwrap() error {
	return e.Err
}

// ListError wraps a list operation error with the prefix.
type ListError struct {
	Prefix string
	Err    error
}

// Error returns a human-readable description of the list failure.
func (e *ListError) Error() string {
	return "kvstore list " + e.Prefix + ": " + e.Err.Error()
}

// Unwrap returns the underlying error for use with errors.Is and errors.As.
func (e *ListError) Unwrap() error {
	return e.Err
}

// ExistsError wraps an exists operation error with the target key.
type ExistsError struct {
	Key string
	Err error
}

// Error returns a human-readable description of the exists failure.
func (e *ExistsError) Error() string {
	return "kvstore exists " + e.Key + ": " + e.Err.Error()
}

// Unwrap returns the underlying error for use with errors.Is and errors.As.
func (e *ExistsError) Unwrap() error {
	return e.Err
}

// IndexQueryError wraps an index query operation error.
type IndexQueryError struct {
	IndexName string
	Reason    string
}

// Error returns a human-readable description of the index query failure.
func (e *IndexQueryError) Error() string {
	return "kvstore index query " + e.IndexName + ": " + e.Reason
}

// IndexScanError wraps an index scan operation error.
type IndexScanError struct {
	IndexName string
	Reason    string
}

// Error returns a human-readable description of the index scan failure.
func (e *IndexScanError) Error() string {
	return "kvstore index scan " + e.IndexName + ": " + e.Reason
}

// EmptyKeyError is returned by MultiGuardedBatchKVStore's
// PutAllIfUnchanged/PutAllIfAllUnchanged when a guard or a write in the
// batch names an empty key.
//
// No state machine can store an empty key -- service.TransactionServicer.Execute
// refuses one identically, wrapped in service.EncodeRequestError, before
// proposing anything -- so this is the SAME refusal expressed at the
// kvstore layer, for a caller that cannot or should not import pkg/service.
// sdk.kvStoreAdapter checks this before issuing the underlying
// ExecuteTransaction RPC so every SDK transport reports the identical typed
// refusal with no round trip, exactly as an embedded, same-process caller
// already does.
type EmptyKeyError struct {
	// Field names what carried the empty key: "guard" or "write".
	Field string
	// Index is the guard's or write's position in its slice.
	Index int
}

// Error returns a human-readable description of the refused key.
func (e *EmptyKeyError) Error() string {
	return "kvstore: " + e.Field + " " + strconv.Itoa(e.Index) + " names an empty key"
}

// IndexRegistrationError wraps an index registration error.
type IndexRegistrationError struct {
	EntityType string
	Err        error
}

// Error returns a human-readable description of the registration failure.
func (e *IndexRegistrationError) Error() string {
	return "kvstore index registration " + e.EntityType + ": " + e.Err.Error()
}

// Unwrap returns the underlying error for use with errors.Is and errors.As.
func (e *IndexRegistrationError) Unwrap() error {
	return e.Err
}
