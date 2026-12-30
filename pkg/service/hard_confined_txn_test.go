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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/compaction"
	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// fakeTxn is a minimal TransactionServicer double recording whether
// Execute was reached, so a refusal can be proven to have
// short-circuited BEFORE the transaction was ever proposed.
type fakeTxn struct {
	TransactionServicer
	called bool
}

func (f *fakeTxn) Execute(_ context.Context, _ []Compare, _, _ []Op) (*TransactionResponse, error) {
	f.called = true
	return &TransactionResponse{Succeeded: true}, nil
}

func (f *fakeTxn) ExecuteWithMode(_ context.Context, _ []Compare, _, _ []Op, _ writemode.Mode) (*TransactionResponse, error) {
	f.called = true
	return &TransactionResponse{Succeeded: true}, nil
}

func (f *fakeTxn) ExecuteEntity(_ context.Context, _ *TransactionEntityRequest) (*TransactionEntityResponse, error) {
	f.called = true
	return &TransactionEntityResponse{Succeeded: true}, nil
}

// fakeBatch is fakeTxn's BatchServicer counterpart.
type fakeBatch struct {
	BatchServicer
	called bool
}

func (f *fakeBatch) Execute(_ context.Context, _ []Op) (*BatchResponse, error) {
	f.called = true
	return nil, nil
}

func (f *fakeBatch) ExecuteWithMode(_ context.Context, _ []Op, _ writemode.Mode) (*BatchResponse, error) {
	f.called = true
	return nil, nil
}

func (f *fakeBatch) ExecuteEntity(_ context.Context, _ *BatchEntityRequest) (*BatchEntityResponse, error) {
	f.called = true
	return &BatchEntityResponse{}, nil
}

func (f *fakeBatch) ImportCommit(_ context.Context, _ string) (*ImportResult, error) {
	f.called = true
	return &ImportResult{}, nil
}

func assertHardConfinedError(t *testing.T, err error) {
	t.Helper()
	var confErr *HardConfinedKeyError
	if !errors.As(err, &confErr) {
		t.Fatalf("error = %v (%T), want *HardConfinedKeyError", err, err)
	}
}

func TestNewHardConfinedTransaction_NilServicePassesThroughNil(t *testing.T) {
	if got := NewHardConfinedTransaction(nil); got != nil {
		t.Fatalf("NewHardConfinedTransaction(nil) = %v, want nil", got)
	}
}

func TestNewHardConfinedBatch_NilServicePassesThroughNil(t *testing.T) {
	if got := NewHardConfinedBatch(nil); got != nil {
		t.Fatalf("NewHardConfinedBatch(nil) = %v, want nil", got)
	}
}

func TestHardConfinedTransaction_RefusesACompareAgainstTheConfinedKey(t *testing.T) {
	ctx := context.Background()
	fake := &fakeTxn{}
	txn := NewHardConfinedTransaction(fake)

	compares := []Compare{{Key: []byte(confinedKey), Result: CompareEqual}}
	if _, err := txn.Execute(ctx, compares, nil, nil); err == nil {
		t.Fatal("Execute with a compare against the confined key succeeded, want a refusal")
	} else {
		assertHardConfinedError(t, err)
	}
	if fake.called {
		t.Fatal("Execute reached the underlying servicer despite the refusal -- a caller could binary-search the compare result")
	}
}

func TestHardConfinedTransaction_RefusesAnOpAgainstTheConfinedKey(t *testing.T) {
	ctx := context.Background()
	fake := &fakeTxn{}
	txn := NewHardConfinedTransaction(fake)

	successOps := []Op{{Type: OpPut, Key: []byte(confinedKey), Value: []byte("x")}}
	if _, err := txn.Execute(ctx, nil, successOps, nil); err == nil {
		t.Fatal("Execute with a success op against the confined key succeeded, want a refusal")
	} else {
		assertHardConfinedError(t, err)
	}
	if fake.called {
		t.Fatal("Execute reached the underlying servicer despite the refusal")
	}

	failureOps := []Op{{Type: OpGet, Key: []byte(confinedKey)}}
	if _, err := txn.Execute(ctx, nil, nil, failureOps); err == nil {
		t.Fatal("Execute with a failure op against the confined key succeeded, want a refusal")
	} else {
		assertHardConfinedError(t, err)
	}
	if fake.called {
		t.Fatal("Execute reached the underlying servicer despite the refusal")
	}

	if _, err := txn.ExecuteWithMode(ctx, nil, successOps, nil, writemode.Sync); err == nil {
		t.Fatal("ExecuteWithMode with a success op against the confined key succeeded, want a refusal")
	} else {
		assertHardConfinedError(t, err)
	}
	if fake.called {
		t.Fatal("ExecuteWithMode reached the underlying servicer despite the refusal")
	}
}

func TestHardConfinedTransaction_RefusesARangeOpOverlappingTheConfinedNamespace(t *testing.T) {
	ctx := context.Background()
	fake := &fakeTxn{}
	txn := NewHardConfinedTransaction(fake)

	ops := []Op{{Type: OpRange, Key: []byte(InternalKeyPrefixSystem + "cluster_b"), RangeEnd: []byte(InternalKeyPrefixSystem + "cluster_d")}}
	if _, err := txn.Execute(ctx, nil, ops, nil); err == nil {
		t.Fatal("Execute with a range op spanning the confined namespace succeeded, want a refusal")
	} else {
		assertHardConfinedError(t, err)
	}
	if fake.called {
		t.Fatal("Execute reached the underlying servicer despite the refusal")
	}
}

// TestHardConfinedTransaction_RefusesARangedGetBeforeTheGuard sends a get of
// a confined key whose range end ("!") sorts below it: as an interval it
// overlaps no confined namespace, but a get reads exactly its key. Both entry
// points must refuse it as a ranged get, ahead of the guard and the servicer.
func TestHardConfinedTransaction_RefusesARangedGetBeforeTheGuard(t *testing.T) {
	ctx := context.Background()
	fake := &fakeTxn{}
	txn := NewHardConfinedTransaction(fake)
	ops := []Op{{Type: OpGet, Key: []byte(InternalKeyPrefixSystem + "cluster_ca/material"), RangeEnd: []byte("!")}}

	calls := map[string]func() error{
		"Execute": func() error {
			_, err := txn.Execute(ctx, nil, ops, nil)
			return err
		},
		"ExecuteWithMode": func() error {
			_, err := txn.ExecuteWithMode(ctx, nil, nil, ops, writemode.WALDurable)
			return err
		},
	}
	for name, call := range calls {
		var rangedGet *TransactionGetRangeEndError
		var encodeErr *EncodeRequestError
		err := call()
		if !errors.As(err, &encodeErr) || !errors.As(err, &rangedGet) {
			t.Fatalf("%s = %v (%T), want a TransactionGetRangeEndError inside an EncodeRequestError", name, err, err)
		}
		if fake.called {
			t.Fatalf("%s reached the underlying servicer despite the refusal", name)
		}
	}
}

func TestHardConfinedTransaction_OrdinaryTransactionsPassThrough(t *testing.T) {
	ctx := context.Background()
	fake := &fakeTxn{}
	txn := NewHardConfinedTransaction(fake)

	compares := []Compare{{Key: []byte("ordinary/key"), Result: CompareEqual}}
	ops := []Op{{Type: OpPut, Key: []byte("ordinary/key"), Value: []byte("x")}}
	if _, err := txn.Execute(ctx, compares, ops, nil); err != nil {
		t.Fatalf("Execute with an ordinary compare and op: %v", err)
	}
	if !fake.called {
		t.Fatal("Execute did not reach the underlying servicer for an ordinary transaction")
	}
}

func TestHardConfinedBatch_RefusesAnOpAgainstTheConfinedKey(t *testing.T) {
	ctx := context.Background()
	fake := &fakeBatch{}
	batch := NewHardConfinedBatch(fake)

	ops := []Op{{Type: OpGet, Key: []byte(confinedKey)}}
	if _, err := batch.Execute(ctx, ops); err == nil {
		t.Fatal("Execute with an op against the confined key succeeded, want a refusal")
	} else {
		assertHardConfinedError(t, err)
	}
	if fake.called {
		t.Fatal("Execute reached the underlying servicer despite the refusal")
	}

	if _, err := batch.ExecuteWithMode(ctx, ops, writemode.Sync); err == nil {
		t.Fatal("ExecuteWithMode with an op against the confined key succeeded, want a refusal")
	} else {
		assertHardConfinedError(t, err)
	}
	if fake.called {
		t.Fatal("ExecuteWithMode reached the underlying servicer despite the refusal")
	}
}

// TestHardConfinedTransaction_ExecuteEntityRefusesTheConfinedEntity is
// go-qrdb#555's B2b regression proof for ExecuteEntity: it proposes
// directly against the host and never calls Execute, so it needs its own
// confinement check rather than relying on Execute's.
func TestHardConfinedTransaction_ExecuteEntityRefusesTheConfinedEntity(t *testing.T) {
	ctx := context.Background()
	fake := &fakeTxn{}
	txn := NewHardConfinedTransaction(fake)

	req := &TransactionEntityRequest{
		Compares: []EntityCompare{{EntityType: confinedEntityType, ID: confinedEntityID, Result: CompareEqual}},
	}
	if _, err := txn.ExecuteEntity(ctx, req); err == nil {
		t.Fatal("ExecuteEntity with a compare against the confined entity succeeded, want a refusal")
	} else {
		assertHardConfinedError(t, err)
	}
	if fake.called {
		t.Fatal("ExecuteEntity reached the underlying servicer despite the refusal")
	}

	req = &TransactionEntityRequest{
		Success: []TransactionEntityOp{{Type: "put", EntityType: confinedEntityType, ID: confinedEntityID, Data: []byte("x")}},
	}
	if _, err := txn.ExecuteEntity(ctx, req); err == nil {
		t.Fatal("ExecuteEntity with a success op against the confined entity succeeded, want a refusal")
	} else {
		assertHardConfinedError(t, err)
	}
	if fake.called {
		t.Fatal("ExecuteEntity reached the underlying servicer despite the refusal")
	}
}

func TestHardConfinedTransaction_ExecuteEntityOrdinaryPassesThrough(t *testing.T) {
	ctx := context.Background()
	fake := &fakeTxn{}
	txn := NewHardConfinedTransaction(fake)

	req := &TransactionEntityRequest{
		Success: []TransactionEntityOp{{Type: "put", EntityType: "items", ID: "1", Data: []byte("x")}},
	}
	if _, err := txn.ExecuteEntity(ctx, req); err != nil {
		t.Fatalf("ExecuteEntity with an ordinary op: %v", err)
	}
	if !fake.called {
		t.Fatal("ExecuteEntity did not reach the underlying servicer for an ordinary request")
	}
}

// TestHardConfinedBatch_ExecuteEntityRefusesTheConfinedEntity is the
// BatchServicer counterpart.
func TestHardConfinedBatch_ExecuteEntityRefusesTheConfinedEntity(t *testing.T) {
	ctx := context.Background()
	fake := &fakeBatch{}
	batch := NewHardConfinedBatch(fake)

	req := &BatchEntityRequest{
		Ops: []BatchEntityOp{{Type: "put", EntityType: confinedEntityType, ID: confinedEntityID, Data: []byte("x")}},
	}
	if _, err := batch.ExecuteEntity(ctx, req); err == nil {
		t.Fatal("ExecuteEntity with an op against the confined entity succeeded, want a refusal")
	} else {
		assertHardConfinedError(t, err)
	}
	if fake.called {
		t.Fatal("ExecuteEntity reached the underlying servicer despite the refusal")
	}
}

// importCommitViaSession drives a chunked import session (ImportBegin, one
// ImportAppend carrying the whole payload, ImportCommit) against batch, so
// these tests exercise the row-key guard through the SAME path a real
// caller reaches it by -- ImportCommit, not the retired single-message
// Import -- without each test managing session plumbing by hand.
func importCommitViaSession(t *testing.T, batch BatchServicer, data string, opts ImportOptions) (*ImportResult, error) {
	t.Helper()
	ctx := context.Background()
	sessionID, err := batch.ImportBegin(ctx, opts)
	if err != nil {
		return nil, err
	}
	if err := batch.ImportAppend(ctx, sessionID, 0, []byte(data)); err != nil {
		_ = batch.ImportAbort(ctx, sessionID)
		return nil, err
	}
	return batch.ImportCommit(ctx, sessionID)
}

// TestHardConfinedBatch_ImportRefusesARowNamingTheConfinedKey is go-qrdb#555's
// B2b regression proof for ImportCommit: it parses a caller-supplied file
// and proposes the resulting ops directly, never calling Execute, so a row
// naming the confined key had no interception point before
// NewHardConfinedBatch started installing a row-key guard on the wrapped
// *BatchService. This uses the REAL BatchService, not a fake: the guard is
// wired by type-asserting the wrapped value, which a fake does not satisfy.
func TestHardConfinedBatch_ImportRefusesARowNamingTheConfinedKey(t *testing.T) {
	host, store := newImportSessionHostWithStore()
	raw := NewBatchService(host, 1)
	batch := NewHardConfinedBatch(raw)

	csvData := "key,value\n" + confinedKey + ",overwrite\n"
	result, err := importCommitViaSession(t, batch, csvData, ImportOptions{
		Format:     "csv",
		KeyField:   "key",
		ValueMode:  "field",
		ValueField: "value",
		SkipHeader: true,
	})
	if err != nil {
		t.Fatalf("ImportCommit: %v", err)
	}
	if result.Total != 1 || result.Failed != 1 || result.Succeeded != 0 {
		t.Fatalf("ImportCommit result = %+v, want the confined row refused as failed, not succeeded", result)
	}
	if store.has(confinedKey) {
		t.Fatal("ImportCommit wrote the confined key despite the row-key guard")
	}
}

// TestHardConfinedBatch_ImportTransactionalAbortsOnTheConfinedKey proves a
// transactional import aborts the whole import (ImportTransactionAbortedError)
// rather than recording a per-row failure, matching every other per-row
// validation ImportCommit already enforces (key/value size limits).
func TestHardConfinedBatch_ImportTransactionalAbortsOnTheConfinedKey(t *testing.T) {
	host := newImportSessionHost()
	raw := NewBatchService(host, 1)
	batch := NewHardConfinedBatch(raw)

	csvData := "key,value\n" + confinedKey + ",overwrite\n"
	_, err := importCommitViaSession(t, batch, csvData, ImportOptions{
		Format:        "csv",
		KeyField:      "key",
		ValueMode:     "field",
		ValueField:    "value",
		SkipHeader:    true,
		Transactional: true,
	})
	var aborted *ImportTransactionAbortedError
	if !errors.As(err, &aborted) {
		t.Fatalf("transactional ImportCommit of a confined row = %v, want *ImportTransactionAbortedError", err)
	}
}

// TestHardConfinedBatch_ImportOrdinaryRowsPassThrough proves an ordinary
// import is unaffected by the guard.
func TestHardConfinedBatch_ImportOrdinaryRowsPassThrough(t *testing.T) {
	host, store := newImportSessionHostWithStore()
	raw := NewBatchService(host, 1)
	batch := NewHardConfinedBatch(raw)

	csvData := "key,value\nordinary-1,v1\n"
	result, err := importCommitViaSession(t, batch, csvData, ImportOptions{
		Format:     "csv",
		KeyField:   "key",
		ValueMode:  "field",
		ValueField: "value",
		SkipHeader: true,
	})
	if err != nil {
		t.Fatalf("ImportCommit: %v", err)
	}
	if result.Succeeded != 1 || result.Failed != 0 {
		t.Fatalf("ImportCommit result = %+v, want the ordinary row to succeed", result)
	}
	if !store.has("ordinary-1") {
		t.Fatal("ImportCommit did not write the ordinary row")
	}
}

// fakeBatchWithOwnGuard is a BatchServicer double that implements
// ImportKeyGuardSetter itself, standing in for a future alternate
// BatchServicer implementation (not *BatchService) that wants its import
// commit confined. It records the installed guard and applies it to every
// imported row, proving NewHardConfinedBatch's installation path works
// through the INTERFACE, not a concrete-type assertion.
type fakeBatchWithOwnGuard struct {
	BatchServicer
	guard func(key string) error
}

func (f *fakeBatchWithOwnGuard) SetImportKeyGuard(guard func(key string) error) {
	f.guard = guard
}

func (f *fakeBatchWithOwnGuard) ImportCommit(_ context.Context, _ string) (*ImportResult, error) {
	if f.guard == nil {
		return nil, errors.New("no guard installed")
	}
	if err := f.guard(confinedKey); err == nil {
		return nil, errors.New("guard did not refuse the confined key")
	}
	return &ImportResult{Total: 1, Succeeded: 1}, nil
}

// TestHardConfinedBatch_InstallsTheGuardThroughTheInterface proves
// NewHardConfinedBatch installs the hard-confinement guard on any
// BatchServicer satisfying ImportKeyGuardSetter, not only a concrete
// *BatchService -- the interface, not a type assertion to one production
// struct, is what a future alternate implementation opts into.
func TestHardConfinedBatch_InstallsTheGuardThroughTheInterface(t *testing.T) {
	fake := &fakeBatchWithOwnGuard{}
	batch := NewHardConfinedBatch(fake)

	if fake.guard == nil {
		t.Fatal("NewHardConfinedBatch did not install a guard on a BatchServicer satisfying ImportKeyGuardSetter")
	}
	if _, err := batch.ImportCommit(context.Background(), "arbitrary-session"); err != nil {
		t.Fatalf("ImportCommit: %v", err)
	}
}

// TestHardConfinedBatch_ImportRefusesWhenTheGuardCouldNotBeInstalled is the
// non-blocking review item: when the wrapped BatchServicer is not a
// *BatchService, NewHardConfinedBatch cannot install the row-key guard
// ImportCommit relies on, and ImportCommit must refuse outright rather than
// commit unguarded -- a fake (or a future alternate BatchServicer
// implementation) gets a typed refusal, not silent, unconfined passthrough.
// The refusal happens before sessionID is ever looked up, so this reaches
// ImportCommit directly rather than driving a whole session through
// ImportBegin/ImportAppend first.
func TestHardConfinedBatch_ImportRefusesWhenTheGuardCouldNotBeInstalled(t *testing.T) {
	ctx := context.Background()
	fake := &fakeBatch{}
	batch := NewHardConfinedBatch(fake)

	_, err := batch.ImportCommit(ctx, "arbitrary-session")
	var guardErr *HardConfinedImportGuardUnavailableError
	if !errors.As(err, &guardErr) {
		t.Fatalf("ImportCommit on a non-*BatchService wrapped value = %v, want *HardConfinedImportGuardUnavailableError", err)
	}
	if fake.called {
		t.Fatal("ImportCommit reached the underlying servicer despite the refusal")
	}
}

func TestHardConfinedBatch_OrdinaryBatchesPassThrough(t *testing.T) {
	ctx := context.Background()
	fake := &fakeBatch{}
	batch := NewHardConfinedBatch(fake)

	ops := []Op{{Type: OpPut, Key: []byte("ordinary/key"), Value: []byte("x")}}
	if _, err := batch.Execute(ctx, ops); err != nil {
		t.Fatalf("Execute with an ordinary op: %v", err)
	}
	if !fake.called {
		t.Fatal("Execute did not reach the underlying servicer for an ordinary batch")
	}
}

// fakeMVCC is a minimal MVCCKVServicer double. It embeds fakeKV for the
// inherited KVServicer surface (already exercised by
// hard_confined_kv_test.go) and implements every MVCCKVServicer-specific
// method directly -- NOT by also embedding MVCCKVServicer, which would
// make every promoted KVServicer method ambiguous between the two
// embedded fields (fakeKV satisfies KVServicer on its own, and
// MVCCKVServicer embeds KVServicer too).
type fakeMVCC struct {
	*fakeKV
	calledRange bool

	// revision is what Range/RangeWithConsistency report as the MVCC
	// revision the read was performed at. Deliberately NOT equal to any
	// plausible count (the store never holds anywhere near this many
	// keys in these tests): a decorator that swaps count and revision --
	// exactly the bug a live cell caught after this fake had hidden it by
	// also encoding the swap -- is now distinguishable from a correct one
	// by this value alone, not merely by both happening to be small
	// integers.
	revision int64
}

func newFakeMVCC() *fakeMVCC { return &fakeMVCC{fakeKV: newFakeKV(), revision: 42} }

// Compile-time interface check.
var _ MVCCKVServicer = (*fakeMVCC)(nil)

func (f *fakeMVCC) PutWithLease(_ context.Context, key string, value []byte, _ int64) (*KeyValue, error) {
	f.store[key] = value
	return &KeyValue{Key: []byte(key), Value: value}, nil
}

func (f *fakeMVCC) PutWithLeaseAndMode(ctx context.Context, key string, value []byte, leaseID int64, _ writemode.Mode) (*KeyValue, error) {
	return f.PutWithLease(ctx, key, value, leaseID)
}

func (f *fakeMVCC) GetRevision(_ context.Context, key string) (*KeyValue, error) {
	return &KeyValue{Key: []byte(key), Value: f.store[key]}, nil
}

func (f *fakeMVCC) GetRevisionWithConsistency(_ context.Context, key string, _ consistency.ReadOptions) (*KeyValue, error) {
	return &KeyValue{Key: []byte(key), Value: f.store[key]}, nil
}

func (f *fakeMVCC) GetAtRevision(_ context.Context, key string, _ int64) (*KeyValue, error) {
	return &KeyValue{Key: []byte(key), Value: f.store[key]}, nil
}

func (f *fakeMVCC) GetAtRevisionWithConsistency(_ context.Context, key string, _ int64, _ consistency.ReadOptions) (*KeyValue, error) {
	return &KeyValue{Key: []byte(key), Value: f.store[key]}, nil
}

// Range filters the fake's store by the half-open interval [start, end),
// matching MVCCKVServicer.Range's own point-form convention (an empty end
// means only the key at start) -- real enough range semantics for
// confinedCountInRange's own sub-range CountOnly query against this fake
// to be meaningful, not just the decorator's post-hoc filter of an
// unconditionally-full answer.
//
// Returns (kvs, count, revision, err), matching MVCCKVServicer.Range's
// own order exactly -- getting this backwards here is what let the
// decorator's identical swap pass every test in this file.
func (f *fakeMVCC) Range(_ context.Context, start, end []byte, opts ...RangeOption) ([]*KeyValue, int64, int64, error) {
	f.calledRange = true
	ro := ApplyRangeOptions(opts)

	var matched []*KeyValue
	if len(end) == 0 {
		if v, ok := f.store[string(start)]; ok {
			matched = append(matched, &KeyValue{Key: start, Value: v})
		}
	} else {
		for k, v := range f.store {
			if k >= string(start) && k < string(end) {
				matched = append(matched, &KeyValue{Key: []byte(k), Value: v})
			}
		}
	}

	total := int64(len(matched))
	if ro.CountOnly {
		return nil, total, f.revision, nil
	}
	return matched, total, f.revision, nil
}

func (f *fakeMVCC) RangeWithConsistency(ctx context.Context, start, end []byte, _ consistency.ReadOptions, opts ...RangeOption) ([]*KeyValue, int64, int64, error) {
	return f.Range(ctx, start, end, opts...)
}

func (f *fakeMVCC) Compact(_ context.Context, _ int64) error { return nil }

func (f *fakeMVCC) CurrentRevision(_ context.Context) (int64, error) { return 1, nil }

func (f *fakeMVCC) RestoreToRevision(_ context.Context, _ *RestoreRevisionRequest) (*RestoreRevisionResult, error) {
	return &RestoreRevisionResult{}, nil
}

func TestNewHardConfinedMVCC_NilServicePassesThroughNil(t *testing.T) {
	if got := NewHardConfinedMVCC(nil); got != nil {
		t.Fatalf("NewHardConfinedMVCC(nil) = %v, want nil", got)
	}
}

func TestHardConfinedMVCC_RevisionMethodsRefuseTheConfinedKey(t *testing.T) {
	ctx := context.Background()
	fake := newFakeMVCC()
	fake.store[confinedKey] = []byte("the cluster CA's private key")
	mvcc := NewHardConfinedMVCC(fake)

	assertConfined := func(t *testing.T, err error) {
		t.Helper()
		var confErr *HardConfinedKeyError
		if !errors.As(err, &confErr) {
			t.Fatalf("error = %v (%T), want *HardConfinedKeyError", err, err)
		}
	}

	if _, err := mvcc.GetRevision(ctx, confinedKey); err == nil {
		t.Fatal("GetRevision succeeded for the confined key, want a refusal")
	} else {
		assertConfined(t, err)
	}
	if _, err := mvcc.GetRevisionWithConsistency(ctx, confinedKey, consistency.ReadOptions{}); err == nil {
		t.Fatal("GetRevisionWithConsistency succeeded for the confined key, want a refusal")
	} else {
		assertConfined(t, err)
	}
	if _, err := mvcc.GetAtRevision(ctx, confinedKey, 1); err == nil {
		t.Fatal("GetAtRevision succeeded for the confined key, want a refusal")
	} else {
		assertConfined(t, err)
	}
	if _, err := mvcc.GetAtRevisionWithConsistency(ctx, confinedKey, 1, consistency.ReadOptions{}); err == nil {
		t.Fatal("GetAtRevisionWithConsistency succeeded for the confined key, want a refusal")
	} else {
		assertConfined(t, err)
	}
	if _, err := mvcc.PutWithLease(ctx, confinedKey, []byte("x"), 1); err == nil {
		t.Fatal("PutWithLease succeeded for the confined key, want a refusal")
	} else {
		assertConfined(t, err)
	}
}

// TestHardConfinedMVCC_RangeFiltersTheConfinedKeyFromAWideOpenSweep is the
// B2 regression proof: Range over this UN-namespaced servicer must not
// surface "__sys:cluster_ca/..." even for a request that would otherwise
// return everything ("from revision 1", the reviewer's own probe shape),
// and it must not refuse the whole call just because that key is present
// -- the false-positive go-qrdb#555's registry-level attempt made.
func TestHardConfinedMVCC_RangeFiltersTheConfinedKeyFromAWideOpenSweep(t *testing.T) {
	ctx := context.Background()
	fake := newFakeMVCC()
	fake.store[confinedKey] = []byte("the cluster CA's private key")
	fake.store["ordinary/a"] = []byte("1")
	mvcc := NewHardConfinedMVCC(fake)

	kvs, count, revision, err := mvcc.Range(ctx, []byte(""), []byte("\xff"), WithRevision(1))
	if err != nil {
		t.Fatalf("Range: %v", err)
	}
	if !fake.calledRange {
		t.Fatal("Range did not reach the underlying servicer")
	}
	if revision != fake.revision {
		t.Fatalf("Range revision = %d, want %d (the underlying servicer's own answer, unfiltered) -- a count/revision swap would report %d here instead",
			revision, fake.revision, count)
	}
	if count != 1 {
		t.Fatalf("Range count = %d, want 1 (the confined key excluded)", count)
	}
	for _, kv := range kvs {
		if string(kv.Key) == confinedKey {
			t.Fatal("Range returned the confined key")
		}
	}
	if len(kvs) != 1 || string(kvs[0].Key) != "ordinary/a" {
		t.Fatalf("Range = %v, want exactly the non-confined key", kvs)
	}
}

// TestHardConfinedMVCC_RangePointFormRefusesTheConfinedKey proves Range's
// point form (end empty, "only the key at start" per
// MVCCKVServicer.Range's own convention) is refused outright like Get,
// rather than filtered down to an empty success -- the same distinction
// hardConfinedKV draws between a point read and an enumeration.
func TestHardConfinedMVCC_RangePointFormRefusesTheConfinedKey(t *testing.T) {
	ctx := context.Background()
	fake := newFakeMVCC()
	fake.store[confinedKey] = []byte("the cluster CA's private key")
	mvcc := NewHardConfinedMVCC(fake)

	_, _, _, err := mvcc.Range(ctx, []byte(confinedKey), nil)
	var confErr *HardConfinedKeyError
	if !errors.As(err, &confErr) {
		t.Fatalf("Range(confinedKey, nil) = %v, want *HardConfinedKeyError", err)
	}
	if fake.calledRange {
		t.Fatal("Range(confinedKey, nil) reached the underlying servicer; the point form must refuse before delegating")
	}
}

// TestHardConfinedMVCC_RangeCountOnlyDoesNotLeakTheConfinedKeysPresence is
// the B2c regression proof: a CountOnly range returns no key-values for
// the decorator's own filter to act on, so without correcting the count
// itself, a caller could learn whether the confined key falls inside
// [start, end) purely from how the total changes -- the exact binary-search
// shape a transaction compare's refusal (not filter) already exists to
// deny on a different surface.
func TestHardConfinedMVCC_RangeCountOnlyDoesNotLeakTheConfinedKeysPresence(t *testing.T) {
	ctx := context.Background()
	fake := newFakeMVCC()
	fake.store[confinedKey] = []byte("the cluster CA's private key")
	fake.store["ordinary/a"] = []byte("1")
	fake.store["ordinary/b"] = []byte("2")
	mvcc := NewHardConfinedMVCC(fake)

	// A wide-open CountOnly range: the raw count (asked of the fake
	// directly, bypassing the decorator) is 3; the decorator's answer must
	// be 2, the count with the confined key excluded.
	_, rawCount, _, err := fake.Range(ctx, []byte(""), []byte("\xff"), WithCountOnly())
	if err != nil || rawCount != 3 {
		t.Fatalf("sanity check: fake.Range raw count = %d, %v; want 3, nil", rawCount, err)
	}

	_, count, revision, err := mvcc.Range(ctx, []byte(""), []byte("\xff"), WithCountOnly())
	if err != nil {
		t.Fatalf("Range(CountOnly): %v", err)
	}
	if count != 2 {
		t.Fatalf("Range(CountOnly) count = %d, want 2 (the confined key excluded, not merely absent from a result slice that was never returned)", count)
	}
	if revision != fake.revision {
		t.Fatalf("Range(CountOnly) revision = %d, want %d -- a count/revision swap would report %d here instead",
			revision, fake.revision, count)
	}

	// A range that does not reach the confined namespace at all must not
	// pay for -- or alter the answer with -- the extra sub-query.
	_, narrowCount, _, err := mvcc.Range(ctx, []byte("ordinary/"), []byte("ordinary0"), WithCountOnly())
	if err != nil {
		t.Fatalf("Range(ordinary/, CountOnly): %v", err)
	}
	if narrowCount != 2 {
		t.Fatalf("Range(ordinary/, CountOnly) count = %d, want 2 (unaffected by a namespace it never overlaps)", narrowCount)
	}
}

// TestHardConfinedMVCC_RangeAtAHistoricalRevisionSubtractsOnlyThen proves
// confinedCountInRange carries the caller's own WithRevision through to
// its sub-query: a historical range must subtract the confined records
// that existed AT that revision, not however many exist in the store now.
// The fake's revision field cannot vary per-call (it has no real MVCC
// history), so this proves the REQUEST reaches the sub-query correctly --
// WithRevision propagating -- which is what the embedded-cell conformance
// assertion in sdk/go/transport/embedded proves end-to-end against a real
// revision history.
func TestHardConfinedMVCC_RangeAtAHistoricalRevisionSubtractsOnlyThen(t *testing.T) {
	ctx := context.Background()
	fake := newFakeMVCC()
	fake.store[confinedKey] = []byte("the cluster CA's private key")
	fake.store["ordinary/a"] = []byte("1")

	var observedRevision int64 = -1
	wrapped := &revisionObservingMVCC{fakeMVCC: fake, observed: &observedRevision}
	mvcc := NewHardConfinedMVCC(wrapped)

	if _, _, _, err := mvcc.Range(ctx, []byte(""), []byte("\xff"), WithRevision(7), WithCountOnly()); err != nil {
		t.Fatalf("Range: %v", err)
	}
	if observedRevision != 7 {
		t.Fatalf("the confined-namespace sub-query saw revision %d, want 7 (the caller's own WithRevision, carried through)", observedRevision)
	}
}

// revisionObservingMVCC wraps fakeMVCC, recording the revision ANY Range
// call (including confinedCountInRange's own sub-query) was asked for.
type revisionObservingMVCC struct {
	*fakeMVCC
	observed *int64
}

func (r *revisionObservingMVCC) Range(ctx context.Context, start, end []byte, opts ...RangeOption) ([]*KeyValue, int64, int64, error) {
	ro := ApplyRangeOptions(opts)
	if ro.CountOnly {
		*r.observed = ro.Revision
	}
	return r.fakeMVCC.Range(ctx, start, end, opts...)
}

func TestHardConfinedMVCC_UnkeyedMethodsPassThrough(t *testing.T) {
	ctx := context.Background()
	mvcc := NewHardConfinedMVCC(newFakeMVCC())

	if err := mvcc.Compact(ctx, 1); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if rev, err := mvcc.CurrentRevision(ctx); err != nil || rev != 1 {
		t.Fatalf("CurrentRevision = %v, %v; want 1, nil", rev, err)
	}
}

// fakeMVCCWithCompactionPolicy adds CompactionPolicyHolder and
// RevisionHistoryReporter to fakeMVCC, the two OPTIONAL capabilities
// pkg/service/compaction_state.go's registryCompactionPolicies.holder
// discovers with a type assertion against whatever value it was handed.
// NewHardConfinedMVCC's wrapper must forward both, or compaction policy
// support silently disappears for anything wrapped by it.
type fakeMVCCWithCompactionPolicy struct {
	*fakeMVCC
	policy       *compaction.Policy
	keepsHistory bool
}

func (f *fakeMVCCWithCompactionPolicy) KeepsRevisionHistory() bool { return f.keepsHistory }

func (f *fakeMVCCWithCompactionPolicy) CompactionPolicy(_ context.Context) (*compaction.Policy, error) {
	return f.policy, nil
}

func (f *fakeMVCCWithCompactionPolicy) SetCompactionPolicy(_ context.Context, policy *compaction.Policy) error {
	f.policy = policy
	return nil
}

func TestHardConfinedMVCC_ForwardsCompactionPolicyCapability(t *testing.T) {
	ctx := context.Background()
	fake := &fakeMVCCWithCompactionPolicy{fakeMVCC: newFakeMVCC(), keepsHistory: true}
	mvcc := NewHardConfinedMVCC(fake)

	holder, ok := mvcc.(CompactionPolicyHolder)
	if !ok {
		t.Fatal("NewHardConfinedMVCC's wrapper does not satisfy CompactionPolicyHolder")
	}
	reporter, ok := mvcc.(RevisionHistoryReporter)
	if !ok {
		t.Fatal("NewHardConfinedMVCC's wrapper does not satisfy RevisionHistoryReporter")
	}
	if !reporter.KeepsRevisionHistory() {
		t.Fatal("KeepsRevisionHistory did not forward to the wrapped servicer's true answer")
	}

	policy := &compaction.Policy{}
	if err := holder.SetCompactionPolicy(ctx, policy); err != nil {
		t.Fatalf("SetCompactionPolicy: %v", err)
	}
	if fake.policy != policy {
		t.Fatal("SetCompactionPolicy did not reach the wrapped servicer")
	}
	got, err := holder.CompactionPolicy(ctx)
	if err != nil || got != policy {
		t.Fatalf("CompactionPolicy = %v, %v; want the policy just set, nil", got, err)
	}
}

func TestHardConfinedMVCC_CompactionPolicyDegradesGracefullyWithoutTheCapability(t *testing.T) {
	ctx := context.Background()
	mvcc := NewHardConfinedMVCC(newFakeMVCC())

	reporter, ok := mvcc.(RevisionHistoryReporter)
	if !ok {
		t.Fatal("the wrapper itself must still satisfy RevisionHistoryReporter even when the inner servicer does not")
	}
	if !reporter.KeepsRevisionHistory() {
		t.Fatal("KeepsRevisionHistory without the capability must default to true (matches quotaMVCCService's own default)")
	}

	holder, ok := mvcc.(CompactionPolicyHolder)
	if !ok {
		t.Fatal("the wrapper itself must still satisfy CompactionPolicyHolder even when the inner servicer does not")
	}
	if policy, err := holder.CompactionPolicy(ctx); err != nil || policy != nil {
		t.Fatalf("CompactionPolicy without the capability = %v, %v; want nil, nil", policy, err)
	}
	var unavailable *CompactionPolicyUnavailableError
	if err := holder.SetCompactionPolicy(ctx, &compaction.Policy{}); !errors.As(err, &unavailable) {
		t.Fatalf("SetCompactionPolicy without the capability = %v, want *CompactionPolicyUnavailableError", err)
	}
}
