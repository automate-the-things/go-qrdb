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

package service_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestTransaction_UnheldLeaseOnlyInTheBranchThatRuns pins, through a real
// MVCC engine, that a put naming a lease the store does not hold (the
// negative sentinel the namespaced wrapper puts in place of an unowned
// lease) is refused as *service.LeaseNotFoundError only when the branch that
// runs carries it: a create-if-absent transaction on a key that exists runs
// its failure branch, so an unheld lease on the unselected put changes
// nothing, while the same lease in the selected branch refuses the whole
// transaction with nothing applied.
func TestTransaction_UnheldLeaseOnlyInTheBranchThatRuns(t *testing.T) {
	svc, _ := newEngineTxn(t)
	mustTxn(t, svc, nil, []service.Op{put("k", "v")}, nil)
	absent := []service.Compare{{Key: []byte("k"), Target: service.CompareVersion, Result: service.CompareEqual}}
	leased := service.Op{Type: service.OpPut, Key: []byte("k"), Value: []byte("new"), LeaseID: -1}
	get := service.Op{Type: service.OpGet, Key: []byte("k")}

	resp := mustTxn(t, svc, absent, []service.Op{leased}, []service.Op{get})
	if resp.Succeeded || len(resp.Responses) != 1 || len(resp.Responses[0].Kvs) != 1 || string(resp.Responses[0].Kvs[0].Value) != "v" {
		t.Fatalf("unheld lease in the unselected branch: succeeded %v responses %+v; want the failure branch's read of v", resp.Succeeded, resp.Responses)
	}

	_, err := svc.Execute(context.Background(), absent, []service.Op{get}, []service.Op{put("other", "x"), leased})
	var notFound *service.LeaseNotFoundError
	if !errors.As(err, &notFound) || notFound.LeaseID != -1 {
		t.Fatalf("unheld lease in the selected branch: err = %v; want LeaseNotFoundError{-1}", err)
	}
	if got := mustTxn(t, svc, nil, []service.Op{{Type: service.OpGet, Key: []byte("other")}, get}, nil); len(got.Responses[0].Kvs) != 0 || string(got.Responses[1].Kvs[0].Value) != "v" {
		t.Fatal("a refused transaction applied its branch's writes")
	}
}
