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
