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

// TestNamespacedTransaction_OpenRangeEnd pins that a transaction's open range
// end (service.Op.OpenEnd) on a namespaced database reads and deletes to
// the end of that database's keys, a key past every finite bound included,
// and never into another tenant's; and that a read's limit, keys-only and
// count-only hold there.
func TestNamespacedTransaction_OpenRangeEnd(t *testing.T) {
	high := "\xff\xff\xff\xff\xff\xff\xff\xff\x01"
	open := []byte{0}
	for name, build := range lockScenes {
		t.Run(name, func(t *testing.T) {
			reg := build(t).registry
			ctx := t.Context()
			txns := map[string]service.TransactionServicer{}
			for _, tenant := range []string{lockTenantA, lockTenantB} {
				txn, err := reg.TransactionService(tenant, lockTestDB)
				if err != nil {
					t.Fatalf("TransactionService(%s): %v", tenant, err)
				}
				txns[tenant] = txn
				var puts []service.Op
				for _, k := range []string{"k/b", "k/a", high} {
					puts = append(puts, service.Op{Type: service.OpPut, Key: []byte(k), Value: []byte(tenant)})
				}
				if _, err := txn.Execute(ctx, nil, puts, nil); err != nil {
					t.Fatalf("puts in %s: %v", tenant, err)
				}
			}
			a := txns[lockTenantA]
			read := func(t *testing.T, op service.Op) service.OpResponse {
				t.Helper()
				resp, err := a.Execute(ctx, nil, []service.Op{op}, nil)
				if err != nil {
					t.Fatalf("read %+v: %v", op, err)
				}
				return resp.Responses[0]
			}

			got := read(t, service.Op{Type: service.OpRange, Key: []byte("k/"), RangeEnd: open, OpenEnd: true})
			if len(got.Kvs) != 3 || got.Count != 3 {
				t.Fatalf("open range = %d kvs count %d, want tenant A's 3 keys", len(got.Kvs), got.Count)
			}
			for _, kv := range got.Kvs {
				if string(kv.Value) != lockTenantA {
					t.Fatalf("open range answered %q = %q, a key of another tenant", kv.Key, kv.Value)
				}
			}
			if string(got.Kvs[0].Key) != "k/a" || string(got.Kvs[2].Key) != high {
				t.Fatalf("open range keys = %q, %q, %q; want the database's own keys", got.Kvs[0].Key, got.Kvs[1].Key, got.Kvs[2].Key)
			}

			got = read(t, service.Op{Type: service.OpRange, Key: []byte("k/"), RangeEnd: open, OpenEnd: true, Limit: 1, KeysOnly: true})
			if len(got.Kvs) != 1 || string(got.Kvs[0].Key) != "k/a" || len(got.Kvs[0].Value) != 0 || got.Count != 3 {
				t.Fatalf("open range limit 1 keys only = %+v count %d, want k/a with no value, count 3", got.Kvs, got.Count)
			}
			got = read(t, service.Op{Type: service.OpRange, Key: []byte("k/b"), RangeEnd: open, OpenEnd: true, CountOnly: true})
			if len(got.Kvs) != 0 || got.Count != 2 {
				t.Fatalf("open count only from k/b = %d kvs count %d, want none and 2", len(got.Kvs), got.Count)
			}

			// A literal one-byte 0x00 range end, as a native REST or gRPC
			// caller sends it, stays a literal bound: a delete from k/b
			// to it removes nothing.
			resp, err := a.Execute(ctx, nil, []service.Op{{Type: service.OpDelete, Key: []byte("k/b"), RangeEnd: open}}, nil)
			if err != nil {
				t.Fatalf("literal 0x00 end delete: %v", err)
			}
			if d := resp.Responses[0].Deleted; d != 0 {
				t.Fatalf("a delete from k/b to a literal 0x00 end removed %d keys, want 0", d)
			}

			resp, err = a.Execute(ctx, nil, []service.Op{{Type: service.OpDelete, Key: []byte("k/b"), RangeEnd: open, OpenEnd: true}}, nil)
			if err != nil {
				t.Fatalf("open delete: %v", err)
			}
			if d := resp.Responses[0].Deleted; d != 2 {
				t.Fatalf("open delete from k/b removed %d keys, want 2", d)
			}
			if got := read(t, service.Op{Type: service.OpRange, Key: []byte("k/"), RangeEnd: open, OpenEnd: true}); len(got.Kvs) != 1 || string(got.Kvs[0].Key) != "k/a" {
				t.Fatalf("after the open delete tenant A holds %d keys, want only k/a", len(got.Kvs))
			}
			// A nested transaction's open range and delete are confined
			// as a top-level op's are: tenant B's keys stay untouched.
			nestedOpen := service.Op{Type: service.OpTxn, Txn: &service.TxnOp{Success: []service.Op{
				{Type: service.OpRange, Key: []byte("k/"), RangeEnd: open, OpenEnd: true, CountOnly: true},
				{Type: service.OpDelete, Key: []byte("k/a"), RangeEnd: open, OpenEnd: true},
			}}}
			resp, err = a.Execute(ctx, nil, []service.Op{nestedOpen}, nil)
			if err != nil {
				t.Fatalf("nested open range and delete: %v", err)
			}
			if inner := resp.Responses[0].Txn; inner == nil || len(inner.Responses) != 2 || inner.Responses[0].Count != 1 || inner.Responses[1].Deleted != 1 {
				t.Fatalf("nested open ops = %+v, want count 1 and one key deleted in tenant A", inner)
			}
			resp, err = txns[lockTenantB].Execute(ctx, nil, []service.Op{{Type: service.OpRange, Key: []byte("k/"), RangeEnd: open, OpenEnd: true, CountOnly: true}}, nil)
			if err != nil {
				t.Fatalf("tenant B count: %v", err)
			}
			if c := resp.Responses[0].Count; c != 3 {
				t.Fatalf("tenant B holds %d keys after tenant A's open delete, want 3", c)
			}
		})
	}
}
