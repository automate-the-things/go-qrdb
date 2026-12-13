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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestQuotaTransactionService_RangedDeleteCredits pins that a transactional
// ranged delete, the form every etcd delete-range takes, gives back the bytes
// of the keys it removed and no others, and that the caller sees prev_kv only
// when it asked for it.
func TestQuotaTransactionService_RangedDeleteCredits(t *testing.T) {
	for name, build := range lockScenes {
		t.Run(name, func(t *testing.T) {
			reg := build(t).registry
			txn, err := reg.TransactionService(lockTenantA, lockTestDB)
			if err != nil {
				t.Fatalf("TransactionService: %v", err)
			}
			acct, _ := newTestAccountant(t, nil)
			q := newQuotaTransactionService(txn, acct, lockTenantA, 1<<20)
			q.credit = true
			ctx := t.Context()
			for _, kv := range []struct {
				key  string
				size int
			}{{"rd/a", 10}, {"rd/b", 20}, {"rd/c", 40}, {"re/z", 7}} {
				put := []service.Op{{Type: service.OpPut, Key: []byte(kv.key), Value: make([]byte, kv.size)}}
				if _, err := q.Execute(ctx, nil, put, nil); err != nil {
					t.Fatalf("put %s: %v", kv.key, err)
				}
			}
			if got := acct.Usage(lockTenantA); got != 77 {
				t.Fatalf("usage after the puts = %d, want 77", got)
			}

			// [rd/a, rd/c) removes a and b: 30 bytes back, c and z kept.
			del := []service.Op{{Type: service.OpDelete, Key: []byte("rd/a"), RangeEnd: []byte("rd/c")}}
			resp, err := q.Execute(ctx, nil, del, nil)
			if err != nil {
				t.Fatalf("ranged delete: %v", err)
			}
			if len(resp.Responses) != 1 || resp.Responses[0].Deleted != 2 || resp.Responses[0].PrevKvs != nil {
				t.Fatalf("ranged delete answered %+v, want one answer, 2 deleted, no prev_kv the caller did not ask for", resp.Responses)
			}
			if del[0].PrevKV {
				t.Fatal("the wrapper set PrevKV on the caller's op")
			}
			if got := acct.Usage(lockTenantA); got != 47 {
				t.Fatalf("usage after the ranged delete = %d, want 47 (its 30 bytes credited)", got)
			}

			// Deleting the same range again removes nothing and credits
			// nothing.
			if _, err := q.Execute(ctx, nil, del, nil); err != nil {
				t.Fatalf("ranged delete again: %v", err)
			}
			if got := acct.Usage(lockTenantA); got != 47 {
				t.Fatalf("usage after deleting an empty range = %d, want 47", got)
			}

			// A caller asking for prev_kv gets it, and the delete is
			// credited once.
			asked := []service.Op{{Type: service.OpDelete, Key: []byte("rd/"), RangeEnd: []byte("rd0"), PrevKV: true}}
			resp, err = q.Execute(ctx, nil, asked, nil)
			if err != nil {
				t.Fatalf("ranged delete with prev_kv: %v", err)
			}
			if len(resp.Responses) != 1 || len(resp.Responses[0].PrevKvs) != 1 || string(resp.Responses[0].PrevKvs[0].Key) != "rd/c" {
				t.Fatalf("ranged delete with prev_kv answered %+v, want rd/c", resp.Responses)
			}
			if got := acct.Usage(lockTenantA); got != 7 {
				t.Fatalf("usage after the prev_kv delete = %d, want 7 (its 40 bytes credited once)", got)
			}
		})
	}
}


// An open-ended delete with no RangeEnd removes every key from Key on, as
// the namespace wrapper reads it: the quota wrapper credits every value it
// removed, not a get of its first key.
func TestQuotaTransactionService_OpenEndDeleteWithoutRangeEndCredits(t *testing.T) {
	for name, build := range lockScenes {
		t.Run(name, func(t *testing.T) {
			reg := build(t).registry
			txn, err := reg.TransactionService(lockTenantA, lockTestDB)
			if err != nil {
				t.Fatalf("TransactionService: %v", err)
			}
			acct, _ := newTestAccountant(t, nil)
			q := newQuotaTransactionService(txn, acct, lockTenantA, 1<<20)
			q.credit = true
			ctx := t.Context()
			for _, kv := range []struct {
				key  string
				size int
			}{{"oa", 5}, {"ob/a", 10}, {"ob/b", 20}, {"oc", 40}} {
				put := []service.Op{{Type: service.OpPut, Key: []byte(kv.key), Value: make([]byte, kv.size)}}
				if _, err := q.Execute(ctx, nil, put, nil); err != nil {
					t.Fatalf("put %s: %v", kv.key, err)
				}
			}
			del := []service.Op{{Type: service.OpDelete, Key: []byte("ob/a"), OpenEnd: true}}
			resp, err := q.Execute(ctx, nil, del, nil)
			if err != nil {
				t.Fatalf("open-ended delete: %v", err)
			}
			if len(resp.Responses) != 1 || resp.Responses[0].Deleted != 3 {
				t.Fatalf("open-ended delete answered %+v, want one answer, 3 deleted", resp.Responses)
			}
			if got := acct.Usage(lockTenantA); got != 5 {
				t.Fatalf("usage after the open-ended delete = %d, want 5 (its 70 bytes credited)", got)
			}
		})
	}
}

// TestRangedDeleteBytes pins which answers credit: the DeletedBytes of the
// ranged deletes of the branch that ran, never a single-key delete's (an
// empty, non-nil RangeEnd included), a put's or a read's, and nothing from a
// response of another shape. The credit needs no prev_kv, so a ranged delete
// whose removed values would pass the reply limit is credited all the same.
func TestRangedDeleteBytes(t *testing.T) {
	ops := []service.Op{
		{Type: service.OpDelete, Key: []byte("a"), RangeEnd: []byte("b")},
		{Type: service.OpDelete, Key: []byte("k"), RangeEnd: []byte("")},
		{Type: service.OpPut, Key: []byte("p"), Value: []byte("v")},
		{Type: service.OpRange, Key: []byte("a"), RangeEnd: []byte("z")},
		{Type: service.OpDelete, Key: []byte("c"), RangeEnd: []byte("d")},
	}
	resp := &service.TransactionResponse{Succeeded: true, Responses: []service.OpResponse{
		{Deleted: 3, DeletedBytes: 1 << 30},
		{Deleted: 1, DeletedBytes: 5},
		{DeletedBytes: 7},
		{DeletedBytes: 11},
		{Deleted: 1, DeletedBytes: 13},
	}}
	if got := rangedDeleteBytes(resp, ops); got != 1<<30+13 {
		t.Fatalf("rangedDeleteBytes = %d, want %d", got, 1<<30+13)
	}
	if got := rangedDeleteBytes(resp, ops[:2]); got != 0 {
		t.Fatalf("rangedDeleteBytes of a mismatched response = %d, want 0", got)
	}
	if got := rangedDeleteBytes(nil, ops); got != 0 {
		t.Fatalf("rangedDeleteBytes(nil) = %d, want 0", got)
	}
}
