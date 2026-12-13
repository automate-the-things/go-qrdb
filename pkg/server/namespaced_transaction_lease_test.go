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

// TestNamespacedTransaction_RefusesAForeignLease proves that two databases
// sharing one lessor cannot attach each other's leases through a
// transaction: a put naming another database's lease, at the top level or in
// a nested branch, in either branch, is refused with
// *service.LeaseNotFoundError and nothing is forwarded; the owner's put is.
func TestNamespacedTransaction_RefusesAForeignLease(t *testing.T) {
	ctx := context.Background()
	lessor := newSharedLessor()
	acmeLeases := newNamespacedLeaseService(lessor, lessor, "acme/app/")
	globexLeases := newNamespacedLeaseService(lessor, lessor, "globex/app/")
	granted, err := acmeLeases.Grant(ctx, 30)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	put := func(id int64) service.Op {
		return service.Op{Type: service.OpPut, Key: []byte("k"), Value: []byte("v"), LeaseID: id}
	}
	nested := func(id int64) service.Op {
		return service.Op{Type: service.OpTxn, Txn: &service.TxnOp{Failure: []service.Op{put(id)}}}
	}
	cases := map[string]struct{ success, failure []service.Op }{
		"top-level success": {success: []service.Op{put(granted.ID)}},
		"top-level failure": {failure: []service.Op{put(granted.ID)}},
		"nested":            {success: []service.Op{nested(granted.ID)}},
	}
	for name, tc := range cases {
		inner := &leaseCountingTxn{}
		globex := newNamespacedTransactionService(inner, "globex/app/")
		globex.leases = globexLeases
		var notFound *service.LeaseNotFoundError
		if _, err := globex.Execute(ctx, nil, tc.success, tc.failure); !errors.As(err, &notFound) || notFound.LeaseID != granted.ID {
			t.Fatalf("%s: Execute = %v, want *service.LeaseNotFoundError for lease %d", name, err, granted.ID)
		}
		if _, err := globex.ExecuteWithMode(ctx, nil, tc.success, tc.failure, writemode.Mode(0)); !errors.As(err, &notFound) {
			t.Fatalf("%s: ExecuteWithMode = %v, want *service.LeaseNotFoundError", name, err)
		}
		if inner.calls != 0 {
			t.Fatalf("%s: a refused transaction was forwarded %d times", name, inner.calls)
		}
	}

	inner := &leaseCountingTxn{}
	unowned := newNamespacedTransactionService(inner, "acme/app/")
	if _, err := unowned.Execute(ctx, nil, []service.Op{put(granted.ID)}, nil); err == nil || inner.calls != 0 {
		t.Fatalf("no lease ownership: Execute = %v after %d forwards, want a refusal", err, inner.calls)
	}

	acme := newNamespacedTransactionService(inner, "acme/app/")
	acme.leases = acmeLeases
	if _, err := acme.Execute(ctx, nil, []service.Op{put(granted.ID), nested(granted.ID)}, []service.Op{put(0)}); err != nil || inner.calls != 1 {
		t.Fatalf("owner: Execute = %v after %d forwards, want it forwarded", err, inner.calls)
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

// TestNamespacedTransaction_ForeignLeaseIsNotStored proves the pre-proposal
// refusal of a foreign lease is marked service.ErrNotStored, so the quota
// gives its reservation back, and keeps its *service.LeaseNotFoundError type,
// through Execute and ExecuteWithMode.
func TestNamespacedTransaction_ForeignLeaseIsNotStored(t *testing.T) {
	ctx := context.Background()
	lessor := newSharedLessor()
	granted, err := newNamespacedLeaseService(lessor, lessor, "acme/app/").Grant(ctx, 30)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	globex := newNamespacedTransactionService(&leaseCountingTxn{}, "globex/app/")
	globex.leases = newNamespacedLeaseService(lessor, lessor, "globex/app/")
	put := []service.Op{{Type: service.OpPut, Key: []byte("k"), Value: []byte("v"), LeaseID: granted.ID}}
	_, execErr := globex.Execute(ctx, nil, put, nil)
	_, modeErr := globex.ExecuteWithMode(ctx, nil, put, nil, writemode.Mode(0))
	for name, err := range map[string]error{"Execute": execErr, "ExecuteWithMode": modeErr} {
		var notFound *service.LeaseNotFoundError
		if !errors.Is(err, service.ErrNotStored) || !errors.As(err, &notFound) {
			t.Fatalf("%s = %v, want *service.LeaseNotFoundError marked ErrNotStored", name, err)
		}
	}
	acct, _ := newTestAccountant(t, nil)
	q := newQuotaTransactionService(globex, acct, "globex", 1<<20)
	if _, err := q.Execute(ctx, nil, []service.Op{{Type: service.OpPut, Key: []byte("k"), Value: make([]byte, 64), LeaseID: granted.ID}}, nil); err == nil {
		t.Fatal("a foreign lease was admitted")
	}
	if got := acct.Usage("globex"); got != 0 {
		t.Fatalf("usage after a refused foreign lease = %d, want 0", got)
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
		})
	}
}
