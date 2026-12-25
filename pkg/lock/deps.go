// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package lock

import (
	"context"
	"errors"
	"strconv"

	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// ---------------------------------------------------------------------------
// Narrow service interfaces used by the lock package.
//
// These are minimal subsets of the fuller interfaces defined in pkg/service.
// pkg/service types satisfy these interfaces structurally, so no explicit
// declaration is required on the service side.
// ---------------------------------------------------------------------------

// TransactionServicer is the minimal transaction interface required by the
// lock package. It covers only the Execute method used for CAS operations.
type TransactionServicer interface {
	Execute(ctx context.Context, compares []Compare, successOps, failureOps []Op) (*TransactionResponse, error)
}

// LeaseServicer is the minimal lease interface required by the lock package.
type LeaseServicer interface {
	Grant(ctx context.Context, ttl int64) (*lease.Lease, error)
	Revoke(ctx context.Context, leaseID int64) error
	KeepAlive(ctx context.Context, leaseID int64) (*lease.Lease, error)
}

// WatchServicer is the minimal watch interface required by the lock package.
type WatchServicer interface {
	Watch(ctx context.Context, key string, opts ...watch.WatchOption) (watch.Watcher, error)
}

// MVCCKVServicer is the minimal MVCC KV interface required by the lock
// package. Only GetRevision and Range are used by lock operations.
//
// GetRevision reports a key it does not hold with an error satisfying
// keyNotFoundError (service.KeyNotFoundError does); every other error is a
// failed read and is returned to the lock caller unchanged.
type MVCCKVServicer interface {
	GetRevision(ctx context.Context, key string) (*kv.KeyValue, error)
	Range(ctx context.Context, start, end []byte, opts ...RangeOption) ([]*kv.KeyValue, int64, int64, error)
}

// keyNotFoundError matches the error GetRevision returns for an absent key.
// It is matched by behaviour because the service package, which defines
// KeyNotFoundError, imports this one.
type keyNotFoundError interface {
	error
	// KeyNotFound returns the key that was not found.
	KeyNotFound() string
}

// isKeyNotFound reports whether err, or an error it wraps, means the key
// does not exist.
func isKeyNotFound(err error) bool {
	var knf keyNotFoundError
	return errors.As(err, &knf)
}

// ---------------------------------------------------------------------------
// Compare-and-swap types (transactions / batch).
//
// These are the canonical definitions. pkg/service aliases them back to
// these types for backward compatibility.
// ---------------------------------------------------------------------------

// CompareTarget selects which field of a key-value is compared in a
// transaction precondition.
type CompareTarget uint8

const (
	// CompareVersion compares the key's version counter.
	CompareVersion CompareTarget = iota

	// CompareCreateRevision compares the key's creation revision.
	CompareCreateRevision

	// CompareModRevision compares the key's modification revision.
	CompareModRevision

	// CompareValue compares the key's value bytes.
	CompareValue

	// CompareLease compares the key's lease ID (0 for no lease or an
	// absent key) with Compare.Lease.
	CompareLease
)

// CompareResult specifies the comparison operator for a transaction
// precondition.
type CompareResult uint8

const (
	// CompareEqual requires the field to be equal to the target.
	CompareEqual CompareResult = iota

	// CompareGreater requires the field to be greater than the target.
	CompareGreater

	// CompareLess requires the field to be less than the target.
	CompareLess

	// CompareNotEqual requires the field to not be equal to the target.
	CompareNotEqual
)

// Compare is a single precondition in a transaction. It checks a field
// of the key-value against a target value using the specified comparison
// operator.
type Compare struct {
	// Key is the key to compare.
	Key []byte

	// Target selects which field to compare.
	Target CompareTarget

	// Result is the comparison operator.
	Result CompareResult

	// Value is the comparison operand when Target is CompareValue.
	Value []byte

	// Version is the comparison operand when Target is CompareVersion.
	Version int64

	// CreateRevision is the comparison operand when Target is
	// CompareCreateRevision.
	CreateRevision int64

	// ModRevision is the comparison operand when Target is
	// CompareModRevision.
	ModRevision int64

	// Lease is the comparison operand when Target is CompareLease.
	Lease int64

	// RangeEnd, when set, makes the compare cover every key in
	// [Key, RangeEnd): it holds when each of them satisfies it, and an empty
	// range compares as one absent key.
	RangeEnd []byte
}

// OpType identifies the type of operation in a transaction or batch.
type OpType uint8

const (
	// OpPut stores a key-value pair.
	OpPut OpType = iota

	// OpGet retrieves a key-value pair.
	OpGet

	// OpDelete removes a key-value pair.
	OpDelete

	// OpRange retrieves a range of key-value pairs.
	OpRange

	// OpTxn is a nested transaction (Op.Txn), evaluated and applied in its
	// parent's revision.
	OpTxn

	// OpUnknown stands for an op type a transport could not map. Nothing
	// maps it, so a transaction or batch carrying it is refused rather than
	// read as the zero value, OpPut, which would overwrite the key.
	OpUnknown OpType = 0xFF
)

// Op is a single operation within a transaction or batch.
type Op struct {
	// Type is the kind of operation.
	Type OpType

	// Key is the target key.
	Key []byte

	// Value is the value for put operations.
	Value []byte

	// RangeEnd defines the end of a range for range operations.
	// When nil, the operation targets a single key. A range end is always
	// literal: a single 0x00 byte is the bound 0x00, not an open end.
	RangeEnd []byte

	// OpenEnd makes a transaction get, range or delete run from Key through
	// the end of the keyspace (etcd's range end of a single 0x00 byte): the
	// RangeEnd it carries, non-empty so every layer sees a range, is not a
	// bound. A namespaced view replaces it with the end of its namespace.
	OpenEnd bool

	// LeaseID attaches a lease to the key for put operations.
	LeaseID int64

	// PrevKV asks a put or delete to answer with the key-values it
	// replaced or removed (OpResponse.PrevKvs).
	PrevKV bool

	// Counted asks a single-key delete to answer how many keys it removed
	// (OpResponse.Deleted), 0 for an absent key, without its previous value:
	// it is proposed in the extended transaction format, as a PrevKV one is.
	Counted bool

	// ExcludeSQLite makes a ranged transaction delete leave in place every
	// key a SQLite database owns (sqlitevfs.DatabaseOfKey), which only its
	// VFS writes, and remove the rest of its range.
	ExcludeSQLite bool

	// SQLiteNamespace is the namespace prefix ("<tenant>/<db>/") a
	// namespaced store's keys carry before a SQLite database's "sqlite/":
	// ExcludeSQLite strips it before asking sqlitevfs.DatabaseOfKey. Only
	// the namespace wrapper sets it, to its own prefix, replacing whatever
	// a caller put there.
	SQLiteNamespace []byte

	// Limit, KeysOnly and CountOnly shape a transaction read's answer as
	// the WithLimit, WithKeysOnly and WithCountOnly range options do: Limit
	// keeps the first Limit keys in the read's order (OpResponse.Count
	// still counts every match), KeysOnly drops the values and CountOnly the
	// key-values. Only a get or range in a transaction reads them.
	Limit     int64
	KeysOnly  bool
	CountOnly bool

	// SortOrder and SortTarget order a transaction read's keys as WithSort
	// does, ascending key order by default, and the revision bounds, each
	// unset at 0, drop the keys outside them as a RangePage's do, all before
	// Limit. A read with any of them answers OpResponse.Matched.
	SortOrder         SortOrder
	SortTarget        SortTarget
	MinModRevision    int64
	MaxModRevision    int64
	MinCreateRevision int64
	MaxCreateRevision int64

	// KeepValue and KeepLease make a transaction's put keep the value, or
	// the lease, its key holds when the put runs, in place of Value and
	// LeaseID, which stay empty. A key absent then refuses the whole
	// transaction.
	KeepValue bool
	KeepLease bool

	// Txn is the nested transaction of an OpTxn.
	Txn *TxnOp
}

// TxnOp is a nested transaction: its compares and the branch each outcome
// runs.
type TxnOp struct {
	Compares []Compare
	Success  []Op
	Failure  []Op
}

// OpResponse is the result of a single operation within a transaction
// or batch.
type OpResponse struct {
	// Kvs contains the key-values returned by get or range operations.
	Kvs []*kv.KeyValue

	// Count is the total number of keys matching the request, which
	// may exceed len(Kvs) when a limit is applied.
	Count int64

	// Matched is the number of keys within the revision bounds of a
	// transaction read that sorts or bounds its keys, before its limit: more
	// keys lie past the page when it exceeds len(Kvs). 0 for any other read.
	Matched int64

	// Succeeded indicates whether the operation completed successfully.
	Succeeded bool

	// Deleted is the number of keys a delete removed.
	Deleted int64

	// DeletedBytes is the value bytes a ranged delete removed, whatever
	// its PrevKV: what a quota settles a delete by.
	DeletedBytes int64

	// KeptBytes is the value bytes a put with KeepValue kept: what a quota
	// charges for the revision it wrote.
	KeptBytes int64

	// PrevKvs are the key-values a put or delete with PrevKV replaced or
	// removed.
	PrevKvs []*kv.KeyValue

	// Txn is a nested transaction's response.
	Txn *TransactionResponse
}

// TransactionResponse is the result of a compare-and-swap transaction.
type TransactionResponse struct {
	// Succeeded is true when all preconditions passed and the success
	// operations were executed; false when preconditions failed and
	// the failure operations were executed.
	Succeeded bool

	// Revision is the global MVCC revision after the transaction.
	Revision int64

	// Responses contains the results of the executed operations
	// (success ops when Succeeded is true, failure ops otherwise).
	Responses []OpResponse

	// DeletedCounted is true when every delete's response reports in
	// Deleted the keys it removed (an etcd-txn entry). A delete answering
	// 0 then removed nothing and did not advance the revision.
	DeletedCounted bool
}

// ---------------------------------------------------------------------------
// Range query options
// ---------------------------------------------------------------------------

// RangeOptions holds the resolved configuration for a range query.
type RangeOptions struct {
	Limit      int64
	Revision   int64
	CountOnly  bool
	KeysOnly   bool
	SortOrder  SortOrder
	SortTarget SortTarget
	// MaxResultBytes, when positive, bounds the key and value bytes a range
	// may collect; see WithMaxResultBytes.
	MaxResultBytes int64
	// Page, when set, asks for one page of the range; see WithPage.
	Page *RangePage
}

// RangePage describes one page of a range: at most Limit keys, of those
// whose mod and create revisions lie within the bounds (a zero bound is
// unbounded), in the range's sort order.
type RangePage struct {
	Limit             int64
	MinModRevision    int64
	MaxModRevision    int64
	MinCreateRevision int64
	MaxCreateRevision int64
}

// Holds reports whether a key with these mod and create revisions lies
// within the page's bounds.
func (p *RangePage) Holds(modRevision, createRevision int64) bool {
	switch {
	case p.MinModRevision != 0 && modRevision < p.MinModRevision:
		return false
	case p.MaxModRevision != 0 && modRevision > p.MaxModRevision:
		return false
	case p.MinCreateRevision != 0 && createRevision < p.MinCreateRevision:
		return false
	case p.MaxCreateRevision != 0 && createRevision > p.MaxCreateRevision:
		return false
	}
	return true
}

// WithPage asks for one page of a range, answered from key metadata so
// that only the page's values are loaded. The count is every key in the
// range at the read's revision, before the page's bounds and limit. The
// keys are those within the page's bounds, in the range's sort order, cut
// to page.Limit; when more keys lie past the limit, one more key follows
// the page, without its value, to say so. Only the page's keys carry
// values: a sort by value reads the values of the range to order it, and
// keeps those of the page alone. A store that does not page ignores the
// option and answers the whole range, which a caller that cuts the page
// itself answers the same.
func WithPage(page RangePage) RangeOption {
	return func(o *RangeOptions) {
		o.Page = &page
	}
}

// RangeOption configures a range query.
type RangeOption func(*RangeOptions)

// WithLimit sets the maximum number of key-values to return.
func WithLimit(limit int64) RangeOption {
	return func(o *RangeOptions) {
		o.Limit = limit
	}
}

// WithRevision reads key-values at the given historical revision.
func WithRevision(rev int64) RangeOption {
	return func(o *RangeOptions) {
		o.Revision = rev
	}
}

// WithCountOnly returns only the count of matching keys without values.
func WithCountOnly() RangeOption {
	return func(o *RangeOptions) {
		o.CountOnly = true
	}
}

// WithKeysOnly returns keys without their values.
func WithKeysOnly() RangeOption {
	return func(o *RangeOptions) {
		o.KeysOnly = true
	}
}

// WithMaxResultBytes bounds the key and value bytes a range may collect. The
// scan stops at the first result that takes the total past n, so no answer
// larger than n is ever held, and the range fails with a
// *ResultTooLargeError carrying n and the bytes read.
func WithMaxResultBytes(n int64) RangeOption {
	return func(o *RangeOptions) {
		o.MaxResultBytes = n
	}
}

// ResultTooLargeError reports a range that crossed its WithMaxResultBytes
// bound: Read is the byte count at the result that crossed Limit.
type ResultTooLargeError struct {
	Limit int64
	Read  int64
}

// Error returns a human-readable description.
func (e *ResultTooLargeError) Error() string {
	return "lock: range result of at least " + strconv.FormatInt(e.Read, 10) +
		" bytes exceeds the limit of " + strconv.FormatInt(e.Limit, 10) + " bytes"
}

// SortOrder specifies the sort direction for range results.
type SortOrder uint8

const (
	// SortNone returns results in natural key order.
	SortNone SortOrder = iota

	// SortAscend returns results in ascending order.
	SortAscend

	// SortDescend returns results in descending order.
	SortDescend
)

// SortTarget specifies which field to sort by.
type SortTarget uint8

const (
	// SortByKey sorts by the key.
	SortByKey SortTarget = iota

	// SortByVersion sorts by the version counter.
	SortByVersion

	// SortByCreateRevision sorts by the creation revision.
	SortByCreateRevision

	// SortByModRevision sorts by the modification revision.
	SortByModRevision

	// SortByValue sorts by the value.
	SortByValue
)

// WithSort configures the sort order and target for range results.
func WithSort(order SortOrder, target SortTarget) RangeOption {
	return func(o *RangeOptions) {
		o.SortOrder = order
		o.SortTarget = target
	}
}

// ApplyRangeOptions resolves variadic RangeOption values into a
// RangeOptions struct.
func ApplyRangeOptions(opts []RangeOption) RangeOptions {
	var ro RangeOptions
	for _, opt := range opts {
		opt(&ro)
	}
	return ro
}
