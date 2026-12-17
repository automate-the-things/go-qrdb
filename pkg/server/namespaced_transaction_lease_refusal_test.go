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

// leaseCountTxn counts the transactions that reach it: a refused one must
// not, so it writes nothing.
type leaseCountTxn struct {
	service.TransactionServicer
	calls int
}

func (c *leaseCountTxn) Execute(context.Context, []service.Compare, []service.Op, []service.Op) (*service.TransactionResponse, error) {
	c.calls++
	return &service.TransactionResponse{Succeeded: true}, nil
}

func (c *leaseCountTxn) ExecuteWithMode(context.Context, []service.Compare, []service.Op, []service.Op, writemode.Mode) (*service.TransactionResponse, error) {
	c.calls++
	return &service.TransactionResponse{Succeeded: true}, nil
}

// errOwnership is a lease ownership check that fails with something other
// than a missing lease.
type errOwnership struct{ err error }

func (e errOwnership) requireOwned(context.Context, int64) error { return e.err }

// guardsInEntry is false, so the check runs before anything is proposed.
func (errOwnership) guardsInEntry() bool { return false }

// ownershipCompare needs no compare: the check runs before proposing.
func (errOwnership) ownershipCompare(int64) (service.Compare, bool) {
	return service.Compare{}, false
}

// Database A grants a lease; a transaction of database B naming it, in
// either branch or inside a nested transaction, is refused with
// *service.LeaseNotFoundError before anything is proposed, as B's
// PutWithLease is. A's own transaction attaches it.
func TestNamespacedTransaction_LeaseOfAnotherDatabaseRefused(t *testing.T) {
	lessor := newSharedLessor()
	leasesA := newNamespacedLeaseService(lessor, lessor, "acme/a/")
	// B's shard keeps no revision history, so it cannot apply the lease
	// guards and decides its leases before proposing (see
	// TestTransaction_ForeignLeaseOnlyFailsItsBranch for a shard that can).
	leasesB := newNamespacedLeaseService(lessor, historylessMVCC{lessor}, "acme/b/")
	ctx := context.Background()
	granted, err := leasesA.Grant(ctx, 30)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	id := granted.ID

	innerB := &leaseCountTxn{}
	txnB := newNamespacedTransactionService(innerB, "acme/b/")
	txnB.leases = leasesB
	put := service.Op{Type: service.OpPut, Key: []byte("k"), Value: []byte("v"), LeaseID: id}
	nested := service.Op{Type: service.OpTxn, Txn: &service.TxnOp{
		Failure: []service.Op{{Type: service.OpTxn}, put},
	}}
	cases := []struct {
		name             string
		success, failure []service.Op
	}{
		{"success", []service.Op{{Type: service.OpDelete, Key: []byte("x")}, put}, nil},
		{"failure", nil, []service.Op{put}},
		{"nested", []service.Op{nested}, nil},
	}
	for _, tc := range cases {
		var notFound *service.LeaseNotFoundError
		_, err := txnB.Execute(ctx, nil, tc.success, tc.failure)
		if !errors.As(err, &notFound) || notFound.LeaseID != id {
			t.Errorf("%s: Execute = %v, want *service.LeaseNotFoundError for lease %d", tc.name, err, id)
		}
		if !errors.Is(err, service.ErrNotStored) {
			t.Errorf("%s: Execute = %v, want it proven not stored", tc.name, err)
		}
		_, err = txnB.ExecuteWithMode(ctx, nil, tc.success, tc.failure, writemode.Mode(0))
		if !errors.As(err, &notFound) {
			t.Errorf("%s: ExecuteWithMode = %v, want *service.LeaseNotFoundError", tc.name, err)
		}
	}
	if innerB.calls != 0 {
		t.Fatalf("database B's refused transactions reached the store %d times, want 0", innerB.calls)
	}
	if _, err := lessor.TimeToLive(ctx, id); err != nil {
		t.Fatalf("A's lease is gone after B's attempts: %v", err)
	}
	if got := len(lessor.kv); got != 1 {
		t.Fatalf("store holds %d keys after B's refused transactions, want only A's ownership record", got)
	}

	innerA := &leaseCountTxn{}
	txnA := newNamespacedTransactionService(innerA, "acme/a/")
	txnA.leases = leasesA
	if _, err := txnA.Execute(ctx, nil, []service.Op{put}, nil); err != nil {
		t.Fatalf("A's own transaction naming its lease: %v", err)
	}
	if innerA.calls != 1 {
		t.Fatalf("A's transaction reached the store %d times, want 1", innerA.calls)
	}
}

// A view with no lease ownership attaches no lease, as PutWithLease does,
// and a put with no lease needs none. Another ownership failure is passed
// through as it is.
func TestNamespacedTransaction_LeaseWithoutOwnership(t *testing.T) {
	ctx := context.Background()
	inner := &leaseCountTxn{}
	txn := newNamespacedTransactionService(inner, "acme/b/")
	var notFound *service.LeaseNotFoundError
	_, err := txn.Execute(ctx, nil, []service.Op{{Type: service.OpPut, Key: []byte("k"), LeaseID: 7}}, nil)
	if !errors.As(err, &notFound) {
		t.Fatalf("Execute with a lease and no ownership = %v, want *service.LeaseNotFoundError", err)
	}
	if err.Error() != notFound.Error() {
		t.Fatalf("refusal reads %q, want the lease error's %q", err.Error(), notFound.Error())
	}
	if _, err := txn.Execute(ctx, nil, []service.Op{{Type: service.OpPut, Key: []byte("k")}}, nil); err != nil {
		t.Fatalf("Execute with no lease: %v", err)
	}
	if inner.calls != 1 {
		t.Fatalf("store reached %d times, want 1 (the unleased put)", inner.calls)
	}

	boom := errors.New("ownership unavailable")
	txn.leases = errOwnership{err: boom}
	if _, err := txn.Execute(ctx, nil, []service.Op{{Type: service.OpPut, Key: []byte("k"), LeaseID: 7}}, nil); !errors.Is(err, boom) || !errors.Is(err, service.ErrNotStored) {
		t.Fatalf("Execute = %v, want the ownership error kept and proven not stored", err)
	}
	if inner.calls != 1 {
		t.Fatalf("store reached %d times after the failed check, want 1", inner.calls)
	}
}

// raftMissLeases is a Raft shard's lease service for a lease its lessor does
// not hold: TimeToLive answers the lessor's *lease.NotFoundError inside a
// *service.ReadError, as service.LeaseService does.
type raftMissLeases struct{ service.LeaseServicer }

func (raftMissLeases) TimeToLive(_ context.Context, id int64) (*lease.Lease, error) {
	return nil, &service.ReadError{Err: &lease.NotFoundError{ID: id}}
}

// A transaction naming a lease a Raft shard no longer holds is refused with
// *service.LeaseNotFoundError, as a standalone shard refuses it, so the
// transports answer not-found rather than an internal read failure.
func TestNamespacedTransaction_RaftLeaseMissIsNotFound(t *testing.T) {
	ctx := context.Background()
	inner := &leaseCountTxn{}
	txn := newNamespacedTransactionService(inner, "acme/b/")
	// A shard without revision history decides the lease before proposing.
	txn.leases = newNamespacedLeaseService(raftMissLeases{}, historylessMVCC{newSharedLessor()}, "acme/b/")
	put := service.Op{Type: service.OpPut, Key: []byte("k"), Value: []byte("v"), LeaseID: 2}

	_, err := txn.Execute(ctx, nil, []service.Op{put}, nil)
	var notFound *service.LeaseNotFoundError
	if !errors.As(err, &notFound) || notFound.LeaseID != 2 {
		t.Fatalf("Execute = %v, want *service.LeaseNotFoundError for lease 2", err)
	}
	var read *service.ReadError
	if errors.As(err, &read) {
		t.Fatalf("Execute = %v, want no *service.ReadError around the lease miss", err)
	}
	if !errors.Is(err, service.ErrNotStored) {
		t.Fatalf("Execute = %v, want it proven not stored", err)
	}
	if inner.calls != 0 {
		t.Fatalf("refused transaction reached the store %d times, want 0", inner.calls)
	}
}
