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
)

// ownsLeases owns exactly the leases in its set.
type ownsLeases map[int64]bool

func (o ownsLeases) requireOwned(_ context.Context, id int64) error {
	if o[id] {
		return nil
	}
	return &service.LeaseNotFoundError{LeaseID: id}
}

// leaseCountingTxn counts the transactions it is handed and stands in for
// the store's lease check: with no compares the success branch runs (a
// nested transaction's success branch too), and a put there naming a lease
// the store does not hold (a negative one) refuses the transaction, as the
// engine does, with nothing applied. It records every lease it was handed.
type leaseCountingTxn struct {
	service.TransactionServicer
	calls  int
	leases []int64
}

func (c *leaseCountingTxn) Execute(_ context.Context, _ []service.Compare, success, failure []service.Op) (*service.TransactionResponse, error) {
	c.calls++
	c.record(success)
	c.record(failure)
	if id := unheldLease(success); id != 0 {
		return nil, &service.LeaseNotFoundError{LeaseID: id}
	}
	return &service.TransactionResponse{Succeeded: true}, nil
}

func (c *leaseCountingTxn) record(ops []service.Op) {
	for _, op := range ops {
		if op.Type == service.OpTxn && op.Txn != nil {
			c.record(op.Txn.Success)
			c.record(op.Txn.Failure)
		} else if op.LeaseID != 0 {
			c.leases = append(c.leases, op.LeaseID)
		}
	}
}

// unheldLease returns the first negative lease a put of the branch that runs
// names, nested success branches included, or 0.
func unheldLease(ops []service.Op) int64 {
	for _, op := range ops {
		if op.Type == service.OpTxn && op.Txn != nil {
			if id := unheldLease(op.Txn.Success); id != 0 {
				return id
			}
		} else if op.Type == service.OpPut && op.LeaseID < 0 {
			return op.LeaseID
		}
	}
	return 0
}

// TestNamespacedTransaction_PutLeaseMustBeOwned: a transactional put, in
// either branch or a nested one, may attach only a lease the namespace
// owns, as namespacedMVCCService.PutWithLease requires. Any other lease
// never reaches the store: it is replaced by a sentinel the store holds no
// lease for, so the transaction is refused as *service.LeaseNotFoundError
// for that lease, marked not stored, only when the branch that runs puts
// it; in a branch that does not run it changes nothing.
func TestNamespacedTransaction_PutLeaseMustBeOwned(t *testing.T) {
	put := func(lease int64) service.Op {
		return service.Op{Type: service.OpPut, Key: []byte("k"), Value: []byte("v"), LeaseID: lease}
	}
	nested := func(op service.Op) service.Op {
		return service.Op{Type: service.OpTxn, Txn: &service.TxnOp{Failure: []service.Op{op}}}
	}
	nestedRun := func(op service.Op) service.Op {
		return service.Op{Type: service.OpTxn, Txn: &service.TxnOp{Success: []service.Op{op}}}
	}
	for name, tc := range map[string]struct {
		success, failure []service.Op
		leases           leaseOwnership
		refused          int64
	}{
		"no lease":                     {success: []service.Op{put(0)}},
		"owned lease":                  {success: []service.Op{put(1)}, leases: ownsLeases{1: true}},
		"foreign lease success":        {success: []service.Op{put(2)}, leases: ownsLeases{1: true}, refused: 2},
		"foreign lease unrun failure":  {failure: []service.Op{put(2)}, leases: ownsLeases{1: true}},
		"foreign lease unrun nested":   {success: []service.Op{nested(put(2))}, leases: ownsLeases{1: true}},
		"foreign lease run nested":     {success: []service.Op{nestedRun(put(3))}, leases: ownsLeases{1: true}, refused: 3},
		"second foreign lease success": {success: []service.Op{put(1), put(4)}, failure: []service.Op{put(2)}, leases: ownsLeases{1: true}, refused: 4},
		"no lease ownership kept":      {success: []service.Op{put(1)}, refused: 1},
	} {
		inner := &leaseCountingTxn{}
		w := newNamespacedTransactionService(inner, "t/db/")
		w.leases = tc.leases
		_, err := w.Execute(context.Background(), nil, tc.success, tc.failure)
		if inner.calls != 1 {
			t.Errorf("%s: %d proposals, want 1", name, inner.calls)
			continue
		}
		for _, id := range inner.leases {
			if owned, _ := tc.leases.(ownsLeases); id > 0 && !owned[id] {
				t.Errorf("%s: unowned lease %d reached the store", name, id)
			}
		}
		var notFound *service.LeaseNotFoundError
		if tc.refused != 0 {
			if !errors.As(err, &notFound) || notFound.LeaseID != tc.refused || !errors.Is(err, service.ErrNotStored) {
				t.Errorf("%s: err = %v; want LeaseNotFoundError{%d} marked not stored", name, err, tc.refused)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: err = %v; want the transaction applied", name, err)
		}
	}
}

// revokedLeases answers every lease as the raft lease service answers a
// revoked one: the lessor's *lease.NotFoundError inside a read error.
type revokedLeases struct{}

func (revokedLeases) requireOwned(_ context.Context, id int64) error {
	return &service.ReadError{Err: &lease.NotFoundError{ID: id}}
}

// failingLeases answers every lookup with a fault that says nothing of the
// lease.
type failingLeases struct{ err error }

func (f failingLeases) requireOwned(context.Context, int64) error { return f.err }

// TestNamespacedTransaction_RevokedLeaseIsNotFound: a Txn put of a revoked
// lease is refused as *service.LeaseNotFoundError for that lease, marked not
// stored, not as the read error the lookup wrapped it in (which every
// transport answers Internal); a lookup fault passes through unchanged.
func TestNamespacedTransaction_RevokedLeaseIsNotFound(t *testing.T) {
	put := []service.Op{{Type: service.OpPut, Key: []byte("k"), Value: []byte("v"), LeaseID: 2}}
	inner := &leaseCountingTxn{}
	w := newNamespacedTransactionService(inner, "t/db/")
	w.leases = revokedLeases{}
	_, err := w.Execute(context.Background(), nil, put, nil)
	var notFound *service.LeaseNotFoundError
	var readErr *service.ReadError
	if !errors.As(err, &notFound) || notFound.LeaseID != 2 || errors.As(err, &readErr) ||
		!errors.Is(err, service.ErrNotStored) || inner.calls != 1 || len(inner.leases) != 1 || inner.leases[0] >= 0 {
		t.Fatalf("revoked lease: err = %v (%T), calls %d, leases %v; want LeaseNotFoundError{2} marked not stored, no read error, the lease never proposed", err, err, inner.calls, inner.leases)
	}

	boom := errors.New("lease table unreachable")
	inner.calls = 0
	w.leases = failingLeases{err: boom}
	_, err = w.Execute(context.Background(), nil, put, nil)
	if !errors.Is(err, boom) || errors.As(err, &notFound) || !errors.Is(err, service.ErrNotStored) || inner.calls != 0 {
		t.Fatalf("lookup fault: err = %v; want the fault itself, marked not stored", err)
	}
}
