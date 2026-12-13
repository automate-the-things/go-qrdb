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

// leaseCountingTxn counts the transactions it is handed.
type leaseCountingTxn struct {
	service.TransactionServicer
	calls int
}

func (c *leaseCountingTxn) Execute(context.Context, []service.Compare, []service.Op, []service.Op) (*service.TransactionResponse, error) {
	c.calls++
	return &service.TransactionResponse{Succeeded: true}, nil
}

// TestNamespacedTransaction_PutLeaseMustBeOwned: a transactional put, in
// either branch or a nested one, may attach only a lease the namespace
// owns, as namespacedMVCCService.PutWithLease requires; any other lease is
// refused as *service.LeaseNotFoundError, marked not stored, before the
// transaction reaches the store.
func TestNamespacedTransaction_PutLeaseMustBeOwned(t *testing.T) {
	put := func(lease int64) service.Op {
		return service.Op{Type: service.OpPut, Key: []byte("k"), Value: []byte("v"), LeaseID: lease}
	}
	nested := func(op service.Op) service.Op {
		return service.Op{Type: service.OpTxn, Txn: &service.TxnOp{Failure: []service.Op{op}}}
	}
	for name, tc := range map[string]struct {
		success, failure []service.Op
		leases           leaseOwnership
		refused          bool
	}{
		"no lease":                {success: []service.Op{put(0)}, refused: false},
		"owned lease":             {success: []service.Op{put(1)}, leases: ownsLeases{1: true}},
		"foreign lease success":   {success: []service.Op{put(2)}, leases: ownsLeases{1: true}, refused: true},
		"foreign lease failure":   {failure: []service.Op{put(2)}, leases: ownsLeases{1: true}, refused: true},
		"foreign lease nested":    {success: []service.Op{nested(put(2))}, leases: ownsLeases{1: true}, refused: true},
		"no lease ownership kept": {success: []service.Op{put(1)}, refused: true},
	} {
		inner := &leaseCountingTxn{}
		w := newNamespacedTransactionService(inner, "t/db/")
		w.leases = tc.leases
		_, err := w.Execute(context.Background(), nil, tc.success, tc.failure)
		var notFound *service.LeaseNotFoundError
		if tc.refused {
			if !errors.As(err, &notFound) || !errors.Is(err, service.ErrNotStored) || inner.calls != 0 {
				t.Errorf("%s: err = %v, calls %d; want LeaseNotFoundError marked not stored, nothing proposed", name, err, inner.calls)
			}
			continue
		}
		if err != nil || inner.calls != 1 {
			t.Errorf("%s: err = %v, calls %d; want the transaction proposed", name, err, inner.calls)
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
		!errors.Is(err, service.ErrNotStored) || inner.calls != 0 {
		t.Fatalf("revoked lease: err = %v (%T), calls %d; want LeaseNotFoundError{2} marked not stored, no read error", err, err, inner.calls)
	}

	boom := errors.New("lease table unreachable")
	w.leases = failingLeases{err: boom}
	_, err = w.Execute(context.Background(), nil, put, nil)
	if !errors.Is(err, boom) || errors.As(err, &notFound) || !errors.Is(err, service.ErrNotStored) || inner.calls != 0 {
		t.Fatalf("lookup fault: err = %v; want the fault itself, marked not stored", err)
	}
}
