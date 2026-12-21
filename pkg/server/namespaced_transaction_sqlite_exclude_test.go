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

// namespacedTxnOf unwraps txn down to its namespace wrapper.
func namespacedTxnOf(t *testing.T, txn service.TransactionServicer) *namespacedTransactionService {
	t.Helper()
	for v := txn; v != nil; {
		if ns, ok := v.(*namespacedTransactionService); ok {
			return ns
		}
		u, ok := v.(service.TransactionUnwrapper)
		if !ok {
			break
		}
		v = u.Unwrap()
	}
	t.Fatalf("%T wraps no namespacedTransactionService", txn)
	return nil
}

// TestNamespacedTransaction_RangedDeleteExcludesNamespacedSQLite pins that a
// ranged delete excluding SQLite (Op.ExcludeSQLite) on a namespaced
// database leaves that database's SQLite keys, which the store holds under
// the database namespace, in place, and removes its ordinary keys.
func TestNamespacedTransaction_RangedDeleteExcludesNamespacedSQLite(t *testing.T) {
	sqliteKeys := []string{"sqlite/app/meta", "sqlite/app/p/1"}
	for name, build := range lockScenes {
		t.Run(name, func(t *testing.T) {
			reg := build(t).registry
			ctx := t.Context()
			txn, err := reg.TransactionService(lockTenantA, lockTestDB)
			if err != nil {
				t.Fatalf("TransactionService: %v", err)
			}
			// A dedicated shard's wrapper has no prefix, a shared one's
			// the database namespace.
			ns := namespacedTxnOf(t, txn)
			// The VFS's keys, written as the store holds them.
			var seed []service.Op
			for _, k := range sqliteKeys {
				seed = append(seed, service.Op{Type: service.OpPut, Key: []byte(ns.prefix + k), Value: []byte("page")})
			}
			if _, err := ns.inner.Execute(ctx, nil, seed, nil); err != nil {
				t.Fatalf("seed SQLite keys: %v", err)
			}
			if _, err := txn.Execute(ctx, nil, []service.Op{{Type: service.OpPut, Key: []byte("k/a"), Value: []byte("v")}}, nil); err != nil {
				t.Fatalf("put k/a: %v", err)
			}

			resp, err := txn.Execute(ctx, nil, []service.Op{{Type: service.OpDelete, Key: []byte("a"), RangeEnd: []byte("z"), ExcludeSQLite: true}}, nil)
			if err != nil {
				t.Fatalf("ranged delete: %v", err)
			}
			if d := resp.Responses[0].Deleted; d != 1 {
				t.Fatalf("ranged delete excluding SQLite removed %d keys, want 1 (k/a)", d)
			}
			for _, k := range sqliteKeys {
				got, err := ns.inner.Execute(ctx, nil, []service.Op{{Type: service.OpGet, Key: []byte(ns.prefix + k)}}, nil)
				if err != nil {
					t.Fatalf("get %s: %v", k, err)
				}
				if len(got.Responses[0].Kvs) != 1 {
					t.Fatalf("the ranged delete removed the database's SQLite key %q", k)
				}
			}
		})
	}
}

// TestNamespacedTransaction_OpenEndWithoutRangeEndStaysInNamespace pins that
// an op marked OpenEnd with no range end is confined as a range: a delete
// from k/b removes only this database's keys from k/b on, never another
// tenant's.
func TestNamespacedTransaction_OpenEndWithoutRangeEndStaysInNamespace(t *testing.T) {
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
				puts := []service.Op{
					{Type: service.OpPut, Key: []byte("k/a"), Value: []byte(tenant)},
					{Type: service.OpPut, Key: []byte("k/b"), Value: []byte(tenant)},
					{Type: service.OpPut, Key: []byte("k/c"), Value: []byte(tenant)},
				}
				if _, err := txn.Execute(ctx, nil, puts, nil); err != nil {
					t.Fatalf("puts in %s: %v", tenant, err)
				}
			}
			resp, err := txns[lockTenantA].Execute(ctx, nil, []service.Op{{Type: service.OpDelete, Key: []byte("k/b"), OpenEnd: true}}, nil)
			if err != nil {
				t.Fatalf("open delete without a range end: %v", err)
			}
			if d := resp.Responses[0].Deleted; d != 2 {
				t.Fatalf("open delete from k/b removed %d keys, want 2", d)
			}
			resp, err = txns[lockTenantB].Execute(ctx, nil, []service.Op{{Type: service.OpRange, Key: []byte("k/"), RangeEnd: []byte("k0"), CountOnly: true}}, nil)
			if err != nil {
				t.Fatalf("tenant B count: %v", err)
			}
			if c := resp.Responses[0].Count; c != 3 {
				t.Fatalf("tenant B holds %d keys after tenant A's open delete, want 3", c)
			}
		})
	}
}
