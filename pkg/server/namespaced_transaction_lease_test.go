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

package server

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// leaseCountingTxn counts the transactions forwarded to it.
type leaseCountingTxn struct {
	service.TransactionServicer
	calls int
}

func (c *leaseCountingTxn) Execute(context.Context, []service.Compare, []service.Op, []service.Op) (*service.TransactionResponse, error) {
	c.calls++
	return &service.TransactionResponse{}, nil
}

func (c *leaseCountingTxn) ExecuteWithMode(ctx context.Context, cmps []service.Compare, s, f []service.Op, _ writemode.Mode) (*service.TransactionResponse, error) {
	return c.Execute(ctx, cmps, s, f)
}

// TestNamespacedTransaction_NoLeaseOwnershipRefuses proves a namespace
// without lease ownership refuses every leased put, nested ones included,
// before anything is forwarded, proven not stored; and a negative lease ID,
// which no grant returns, is refused the same way.
func TestNamespacedTransaction_NoLeaseOwnershipRefuses(t *testing.T) {
	ctx := context.Background()
	put := func(id int64) service.Op {
		return service.Op{Type: service.OpPut, Key: []byte("k"), Value: []byte("v"), LeaseID: id}
	}
	nested := service.Op{Type: service.OpTxn, Txn: &service.TxnOp{Failure: []service.Op{put(5)}}}
	inner := &leaseCountingTxn{}
	unowned := newNamespacedTransactionService(inner, "acme/app/")
	var notFound *service.LeaseNotFoundError
	if _, err := unowned.Execute(ctx, nil, []service.Op{nested}, nil); !errors.As(err, &notFound) || !errors.Is(err, service.ErrNotStored) {
		t.Fatalf("no lease ownership: Execute = %v, want *service.LeaseNotFoundError marked not stored", err)
	}
	owned := newNamespacedTransactionService(inner, "acme/app/")
	owned.leases = newNamespacedLeaseService(newSharedLessor(), nil, "acme/app/")
	if _, err := owned.ExecuteWithMode(ctx, nil, nil, []service.Op{put(-3)}, writemode.Mode(0)); !errors.As(err, &notFound) || notFound.LeaseID != -3 {
		t.Fatalf("negative lease: ExecuteWithMode = %v, want *service.LeaseNotFoundError", err)
	}
	if inner.calls != 0 {
		t.Fatalf("a refused transaction was forwarded %d times", inner.calls)
	}
}

// readingLessor answers TimeToLive for a lease it does not have as the
// replicated LeaseService does: the lessor's not-found inside a read failure.
type readingLessor struct{ *sharedLessor }

func (l readingLessor) TimeToLive(ctx context.Context, id int64) (*lease.Lease, error) {
	got, err := l.sharedLessor.TimeToLive(ctx, id)
	var notFound *service.LeaseNotFoundError
	if errors.As(err, &notFound) {
		return nil, &service.ReadError{Err: &lease.NotFoundError{ID: id}}
	}
	return got, err
}

// TestNamespacedTransaction_RevokedLeaseIsNotFound proves that a put naming
// a lease its database owned but has since revoked is not refused before the
// proposal -- the apply refuses it on the branch that runs -- while
// requireOwned, for a plain leased put, answers *service.LeaseNotFoundError,
// the error every transport answers as the lease not found, not the
// lessor's read failure.
func TestNamespacedTransaction_RevokedLeaseIsNotFound(t *testing.T) {
	ctx := context.Background()
	shared := newSharedLessor()
	lessor := readingLessor{shared}
	leases := newNamespacedLeaseService(lessor, shared, "acme/app/")
	granted, err := leases.Grant(ctx, 30)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	if err := leases.Revoke(ctx, granted.ID); err != nil {
		t.Fatalf("Revoke: %v", err)
	}
	inner := &leaseCountingTxn{}
	txn := newNamespacedTransactionService(inner, "acme/app/")
	txn.leases = leases
	put := []service.Op{{Type: service.OpPut, Key: []byte("k"), Value: []byte("v"), LeaseID: granted.ID}}
	if _, err := txn.Execute(ctx, nil, put, nil); err != nil {
		t.Fatalf("Execute = %v, want it forwarded for the apply to judge", err)
	}
	if inner.calls != 1 {
		t.Fatalf("the transaction was forwarded %d times, want 1", inner.calls)
	}
	var notFound *service.LeaseNotFoundError
	if err := leases.requireOwned(ctx, granted.ID); !errors.As(err, &notFound) {
		t.Fatalf("requireOwned = %v, want *service.LeaseNotFoundError", err)
	}
}

// historylessMVCC is the MVCC view of a KV state machine that keeps no
// revision history, which applies no nested transaction.
type historylessMVCC struct{ *sharedLessor }

func (historylessMVCC) KeepsRevisionHistory() bool { return false }

// leaseRecordingTxn records the branches forwarded to it.
type leaseRecordingTxn struct {
	service.TransactionServicer
	success, failure []service.Op
	calls            int
}

func (r *leaseRecordingTxn) Execute(_ context.Context, _ []service.Compare, s, f []service.Op) (*service.TransactionResponse, error) {
	r.calls++
	r.success, r.failure = s, f
	return &service.TransactionResponse{Succeeded: true, Responses: make([]service.OpResponse, len(s))}, nil
}

func (r *leaseRecordingTxn) ExecuteWithMode(ctx context.Context, cmps []service.Compare, s, f []service.Op, _ writemode.Mode) (*service.TransactionResponse, error) {
	return r.Execute(ctx, cmps, s, f)
}

// TestNamespacedTransaction_HistorylessStateMachineDecidesLeasesFirst proves
// that over a state machine without revision history, which cannot apply
// the nested lease guard, a transaction is forwarded unguarded: a put naming
// the namespace's own lease goes as written, and one naming another
// namespace's lease, or a revoked one, in either branch or nested, is
// refused before anything is forwarded, proven not stored.
func TestNamespacedTransaction_HistorylessStateMachineDecidesLeasesFirst(t *testing.T) {
	ctx := context.Background()
	shared := newSharedLessor()
	acme := newNamespacedLeaseService(shared, historylessMVCC{shared}, "acme/app/")
	globex := newNamespacedLeaseService(shared, historylessMVCC{shared}, "globex/app/")
	if acme.guardsInEntry() {
		t.Fatal("guardsInEntry over a historyless state machine = true, want false")
	}
	own, err := acme.Grant(ctx, 30)
	if err != nil {
		t.Fatalf("Grant(acme): %v", err)
	}
	foreign, err := globex.Grant(ctx, 30)
	if err != nil {
		t.Fatalf("Grant(globex): %v", err)
	}
	revoked, err := acme.Grant(ctx, 30)
	if err != nil {
		t.Fatalf("Grant(acme, revoked): %v", err)
	}
	if err := acme.Revoke(ctx, revoked.ID); err != nil {
		t.Fatalf("Revoke: %v", err)
	}
	inner := &leaseRecordingTxn{}
	txn := newNamespacedTransactionService(inner, "acme/app/")
	txn.leases = acme
	put := func(id int64) service.Op {
		return service.Op{Type: service.OpPut, Key: []byte("k"), Value: []byte("v"), LeaseID: id}
	}
	resp, err := txn.Execute(ctx, nil, []service.Op{put(own.ID)}, nil)
	if err != nil || !resp.Succeeded {
		t.Fatalf("own lease: resp=%+v err=%v, want success", resp, err)
	}
	if len(inner.success) != 1 || inner.success[0].Type != service.OpPut || inner.success[0].LeaseID != own.ID {
		t.Fatalf("own lease: forwarded %+v, want the put alone, unguarded", inner.success)
	}
	for name, id := range map[string]int64{"foreign": foreign.ID, "revoked": revoked.ID} {
		nested := service.Op{Type: service.OpTxn, Txn: &service.TxnOp{Failure: []service.Op{put(id)}}}
		var notFound *service.LeaseNotFoundError
		if _, err := txn.Execute(ctx, nil, nil, []service.Op{nested}); !errors.As(err, &notFound) || notFound.LeaseID != id || !errors.Is(err, service.ErrNotStored) {
			t.Fatalf("%s lease in a nested unselected branch: err=%v, want *service.LeaseNotFoundError for %d not stored", name, err, id)
		}
	}
	if inner.calls != 1 {
		t.Fatalf("forwarded %d transactions, want only the owned one", inner.calls)
	}
}

// TestNamespacedTransaction_LegacyAndBoundaryLeasedPutsAreNotGuarded proves
// that a guard is added only where it cannot make a valid request refusable:
// on a shard that has not activated the extended format, a leased put in a
// request of the legacy shape is decided before proposal
// and forwarded without a nested guard (the shard may not have activated
// the extended format), and so is one at protocol.MaxTxnDepth, which a guard
// one level below would push past the bound. A lease of another namespace is
// refused in both before anything is forwarded.
// extInactiveTxn is a transaction service whose shard has not activated the
// extended transaction format.
type extInactiveTxn struct{ *leaseRecordingTxn }

func (extInactiveTxn) ExtendedFormatActive() bool { return false }

func TestNamespacedTransaction_LegacyAndBoundaryLeasedPutsAreNotGuarded(t *testing.T) {
	ctx := context.Background()
	shared := newSharedLessor()
	acme := newNamespacedLeaseService(shared, shared, "acme/app/")
	globex := newNamespacedLeaseService(shared, shared, "globex/app/")
	if !acme.guardsInEntry() {
		t.Fatal("guardsInEntry = false, want a state machine that applies guards")
	}
	own, err := acme.Grant(ctx, 30)
	if err != nil {
		t.Fatalf("Grant(acme): %v", err)
	}
	foreign, err := globex.Grant(ctx, 30)
	if err != nil {
		t.Fatalf("Grant(globex): %v", err)
	}
	put := func(id int64) []service.Op {
		return []service.Op{{Type: service.OpPut, Key: []byte("k"), Value: []byte("v"), LeaseID: id}}
	}
	nest := func(ops []service.Op, levels int) []service.Op {
		for range levels {
			ops = []service.Op{{Type: service.OpTxn, Txn: &service.TxnOp{Success: ops}}}
		}
		return ops
	}
	for name, levels := range map[string]int{"legacy put": 0, "put at the depth bound": protocol.MaxTxnDepth} {
		inner := &leaseRecordingTxn{}
		txn := newNamespacedTransactionService(extInactiveTxn{inner}, "acme/app/")
		txn.leases = acme
		if _, err := txn.Execute(ctx, nil, nest(put(own.ID), levels), nil); err != nil {
			t.Fatalf("%s: Execute = %v, want forwarded", name, err)
		}
		if got := opsDepth(protocol.MaxTxnDepth+1, inner.success); got != levels {
			t.Errorf("%s: forwarded %d levels deep, want %d (no guard)", name, got, levels)
		}
		var notFound *service.LeaseNotFoundError
		calls := inner.calls
		if _, err := txn.Execute(ctx, nil, nest(put(foreign.ID), levels), nil); !errors.As(err, &notFound) || !errors.Is(err, service.ErrNotStored) || inner.calls != calls {
			t.Errorf("%s: foreign lease: Execute = %v, %d forwards; want *service.LeaseNotFoundError not stored, none", name, err, inner.calls-calls)
		}
	}
	// A request that needs the extended format anyway still has its guard.
	inner := &leaseRecordingTxn{}
	txn := newNamespacedTransactionService(inner, "acme/app/")
	txn.leases = acme
	if _, err := txn.Execute(ctx, nil, nest(put(own.ID), 1), nil); err != nil {
		t.Fatalf("nested put: Execute = %v", err)
	}
	if got := opsDepth(protocol.MaxTxnDepth+1, inner.success); got != 2 {
		t.Errorf("nested put forwarded %d levels deep, want 2 (guarded)", got)
	}
}

// TestTransaction_RevokedLeaseOnlyFailsItsBranch proves, through the
// registered services, that a revoked lease named only in the branch that
// does not run fails nothing, and named in the branch that runs refuses the
// transaction with *service.LeaseNotFoundError.
func TestTransaction_RevokedLeaseOnlyFailsItsBranch(t *testing.T) {
	for name, build := range lockScenes {
		t.Run(name, func(t *testing.T) {
			reg := build(t).registry
			ctx := t.Context()
			txn, err := reg.TransactionService(lockTenantA, lockTestDB)
			if err != nil {
				t.Fatalf("TransactionService: %v", err)
			}
			leases, err := reg.LeaseService(lockTenantA, lockTestDB)
			if err != nil {
				t.Fatalf("LeaseService: %v", err)
			}
			id := grantLease(t, reg)
			if err := leases.Revoke(ctx, id); err != nil {
				t.Fatalf("Revoke: %v", err)
			}
			leased := []service.Op{{Type: service.OpPut, Key: []byte("revoked-leased"), Value: []byte("v"), LeaseID: id}}
			plain := []service.Op{{Type: service.OpPut, Key: []byte("revoked-plain"), Value: []byte("v")}}
			resp, err := txn.Execute(ctx, nil, plain, leased)
			if err != nil || !resp.Succeeded {
				t.Fatalf("revoked lease in the unselected branch: resp=%+v err=%v, want success", resp, err)
			}
			var notFound *service.LeaseNotFoundError
			if _, err := txn.Execute(ctx, nil, leased, plain); !errors.As(err, &notFound) {
				t.Fatalf("revoked lease in the selected branch: err=%v, want *service.LeaseNotFoundError", err)
			}
			acct, _ := newTestAccountant(t, nil)
			q := newQuotaTransactionService(txn, acct, lockTenantA, 1<<20)
			if _, err := q.Execute(ctx, nil, leased, plain); !errors.As(err, &notFound) || !errors.Is(err, service.ErrNotStored) {
				t.Fatalf("quota: revoked lease in the selected branch: err=%v, want *service.LeaseNotFoundError not stored", err)
			}
			if got := acct.Usage(lockTenantA); got != 0 {
				t.Fatalf("usage after the apply refused a revoked lease = %d, want 0", got)
			}
		})
	}
}

// TestTransaction_ForeignLeaseOnlyFailsItsBranch proves, through the
// registered services, that a lease another database holds -- granted
// before the proposal or between any check and the apply alike, since the
// ownership is decided in the applying entry -- fails a transaction only on
// the branch that runs, nested branches included, as the lease not found,
// proven not stored so the quota gives its reservation back; and that the
// owner's leased put applies, bound to its lease, answering one response per
// op it sent.
func TestTransaction_ForeignLeaseOnlyFailsItsBranch(t *testing.T) {
	for name, build := range lockScenes {
		t.Run(name, func(t *testing.T) {
			reg := build(t).registry
			ctx := t.Context()
			txn, err := reg.TransactionService(lockTenantA, lockTestDB)
			if err != nil {
				t.Fatalf("TransactionService: %v", err)
			}
			mvcc, err := reg.MVCCService(lockTenantA, lockTestDB)
			if err != nil {
				t.Fatalf("MVCCService: %v", err)
			}
			foreignLeases, err := reg.LeaseService(lockTenantB, lockTestDB)
			if err != nil {
				t.Fatalf("LeaseService(B): %v", err)
			}
			foreign, err := foreignLeases.Grant(ctx, 60)
			if err != nil {
				t.Fatalf("Grant(B): %v", err)
			}
			own := grantLease(t, reg)
			ownLeases, err := reg.LeaseService(lockTenantA, lockTestDB)
			if err != nil {
				t.Fatalf("LeaseService(A): %v", err)
			}
			// On a dedicated shard each database has its own lessor, so B's
			// lease ID may name a lease of A's own; foreign means A's lease
			// service does not find it.
			_, ttlErr := ownLeases.TimeToLive(ctx, foreign.ID)
			foreignHere := ttlErr != nil
			leased := func(key string, id int64) []service.Op {
				return []service.Op{{Type: service.OpPut, Key: []byte(key), Value: []byte("v"), LeaseID: id}}
			}
			plain := leased("foreign-plain", 0)
			nestedForeign := []service.Op{{Type: service.OpTxn, Txn: &service.TxnOp{Success: leased("foreign-nested", foreign.ID)}}}

			ownNested := []service.Op{{Type: service.OpTxn, Txn: &service.TxnOp{Success: leased("own-nested", own)}}}
			var resp *service.TransactionResponse
			if foreignHere {
				testForeignLease(t, txn, mvcc, foreign.ID, plain, leased, nestedForeign)
			}
			resp, err = txn.Execute(ctx, nil, append(leased("own-top", own), ownNested...), nil)
			if err != nil || !resp.Succeeded || len(resp.Responses) != 2 || resp.Responses[1].Txn == nil || len(resp.Responses[1].Txn.Responses) != 1 {
				t.Fatalf("owner's leased puts: resp=%+v err=%v, want two responses, the nested one with one", resp, err)
			}
			for _, key := range []string{"own-top", "own-nested"} {
				kv, err := mvcc.GetRevision(ctx, key)
				if err != nil || kv.LeaseID != own {
					t.Fatalf("%s: kv=%+v err=%v, want it stored under lease %d", key, kv, err, own)
				}
			}
		})
	}
}

// testForeignLease runs TestTransaction_ForeignLeaseOnlyFailsItsBranch's
// checks of a lease another database holds.
func testForeignLease(t *testing.T, txn service.TransactionServicer, mvcc service.MVCCKVServicer, foreign int64, plain []service.Op, leased func(string, int64) []service.Op, nestedForeign []service.Op) {
	t.Helper()
	ctx := t.Context()
	resp, err := txn.Execute(ctx, nil, plain, leased("foreign-else", foreign))
	if err != nil || !resp.Succeeded || len(resp.Responses) != 1 {
		t.Fatalf("foreign lease in the unselected branch: resp=%+v err=%v, want success with one response", resp, err)
	}
	for what, success := range map[string][]service.Op{"top-level": leased("foreign-then", foreign), "nested": append(leased("foreign-sibling", 0), nestedForeign...)} {
		var notFound *service.LeaseNotFoundError
		_, err := txn.Execute(ctx, nil, success, nil)
		if !errors.As(err, &notFound) || notFound.LeaseID != foreign || !errors.Is(err, service.ErrNotStored) {
			t.Fatalf("%s foreign lease in the selected branch: err=%v, want *service.LeaseNotFoundError{%d} not stored", what, err, foreign)
		}
	}
	for _, key := range []string{"foreign-then", "foreign-sibling", "foreign-nested", "foreign-else"} {
		if _, err := mvcc.GetRevision(ctx, key); err == nil {
			t.Fatalf("%s was stored", key)
		}
	}

	acct, _ := newTestAccountant(t, nil)
	q := newQuotaTransactionService(txn, acct, lockTenantA, 1<<20)
	if _, err := q.Execute(ctx, nil, leased("foreign-quota", foreign), nil); err == nil {
		t.Fatal("the quota wrapper admitted a foreign lease")
	}
	if got := acct.Usage(lockTenantA); got != 0 {
		t.Fatalf("usage after a refused foreign lease = %d, want 0", got)
	}
}
