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

// TestWithRangedDeletePrevKV pins which ops get prev_kv: ranged deletes the
// caller did not flag, never a single-key delete (an empty, non-nil RangeEnd
// included), a put or a read, and never the caller's own slice.
func TestWithRangedDeletePrevKV(t *testing.T) {
	in := []service.Op{
		{Type: service.OpDelete, Key: []byte("a"), RangeEnd: []byte("b")},
		{Type: service.OpDelete, Key: []byte("k"), RangeEnd: []byte("")},
		{Type: service.OpPut, Key: []byte("p"), Value: []byte("v")},
		{Type: service.OpRange, Key: []byte("a"), RangeEnd: []byte("z")},
	}
	out, set := withRangedDeletePrevKV(in)
	if !set || !out[0].PrevKV || out[1].PrevKV || out[2].PrevKV || out[3].PrevKV {
		t.Fatalf("withRangedDeletePrevKV = %+v, %v; want prev_kv on the ranged delete only", out, set)
	}
	if in[0].PrevKV {
		t.Fatal("withRangedDeletePrevKV changed the caller's ops")
	}
	single := in[1:]
	if out, set := withRangedDeletePrevKV(single); set || &out[0] != &single[0] {
		t.Fatal("ops without a ranged delete were not returned as is")
	}
}
