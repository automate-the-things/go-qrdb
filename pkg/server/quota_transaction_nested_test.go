// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package server

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// nestedTxn wraps ops in a nested transaction whose compare holds when held
// is true: a version compare on a key no test writes.
func nestedTxn(held bool, success, failure []service.Op) service.Op {
	version := int64(0)
	if !held {
		version = 7
	}
	return service.Op{Type: service.OpTxn, Txn: &service.TxnOp{
		Compares: []service.Compare{{Key: []byte("nested-guard"), Target: service.CompareVersion, Result: service.CompareEqual, Version: version}},
		Success:  success,
		Failure:  failure,
	}}
}

// A put nested in a transaction is charged like a top-level one: past
// MaxStorageBytes the transaction is refused and stores nothing.
func TestQuotaTransactionService_NestedPutIsCharged(t *testing.T) {
	for name, build := range lockScenes {
		t.Run(name, func(t *testing.T) {
			reg := build(t).registry
			txn, err := reg.TransactionService(lockTenantA, lockTestDB)
			if err != nil {
				t.Fatalf("TransactionService: %v", err)
			}
			mvcc, err := reg.MVCCService(lockTenantA, lockTestDB)
			if err != nil {
				t.Fatalf("MVCCService: %v", err)
			}
			acct, _ := newTestAccountant(t, nil)
			q := newQuotaTransactionService(txn, acct, lockTenantA, 100)
			ctx := t.Context()
			key := []byte("nested-put-over-quota")
			deep := nestedTxn(true, []service.Op{nestedTxn(true, []service.Op{{Type: service.OpPut, Key: key, Value: make([]byte, 200)}}, nil)}, nil)
			if _, err := q.Execute(ctx, nil, []service.Op{deep}, nil); err == nil {
				t.Fatal("a nested put past MaxStorageBytes was admitted")
			}
			if _, err := mvcc.GetRevision(ctx, string(key)); err == nil {
				t.Fatal("the refused nested put was stored")
			}
			if got := acct.Usage(lockTenantA); got != 0 {
				t.Fatalf("usage after a refused nested put = %d, want 0", got)
			}
		})
	}
}

// The reservation settles to the nested branch that ran: a nested
// transaction whose compare fails keeps only its failure branch's bytes.
func TestQuotaTransactionService_NestedSettleFollowsBranch(t *testing.T) {
	for name, build := range lockScenes {
		t.Run(name, func(t *testing.T) {
			reg := build(t).registry
			txn, err := reg.TransactionService(lockTenantA, lockTestDB)
			if err != nil {
				t.Fatalf("TransactionService: %v", err)
			}
			acct, _ := newTestAccountant(t, nil)
			q := newQuotaTransactionService(txn, acct, lockTenantA, 1<<20)
			ctx := t.Context()
			op := nestedTxn(false,
				[]service.Op{{Type: service.OpPut, Key: []byte("nested-big"), Value: make([]byte, 500)}},
				[]service.Op{{Type: service.OpPut, Key: []byte("nested-small"), Value: make([]byte, 30)}})
			resp, err := q.Execute(ctx, nil, []service.Op{op}, nil)
			if err != nil {
				t.Fatalf("Execute: %v", err)
			}
			if !resp.Succeeded || len(resp.Responses) != 1 || resp.Responses[0].Txn == nil || resp.Responses[0].Txn.Succeeded {
				t.Fatalf("response = %+v, want the outer success and the nested failure branch", resp)
			}
			if got := acct.Usage(lockTenantA); got != 30 {
				t.Fatalf("usage = %d, want 30 (the nested failure branch's put)", got)
			}
		})
	}
}

// A ranged delete, top-level or nested, credits back the bytes it removed,
// and the caller sees one response per op it sent.
func TestQuotaTransactionService_RangedAndNestedDeleteCredit(t *testing.T) {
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
			var puts []service.Op
			for _, k := range []string{"rd/a", "rd/b", "rd/c", "nd/a", "nd/b"} {
				puts = append(puts, service.Op{Type: service.OpPut, Key: []byte(k), Value: make([]byte, 40)})
			}
			if _, err := q.Execute(ctx, nil, puts, nil); err != nil {
				t.Fatalf("put: %v", err)
			}
			if got := acct.Usage(lockTenantA); got != 200 {
				t.Fatalf("usage after the puts = %d, want 200", got)
			}
			resp, err := q.Execute(ctx, nil, []service.Op{{Type: service.OpDelete, Key: []byte("rd/"), RangeEnd: []byte("rd0")}}, nil)
			if err != nil {
				t.Fatalf("ranged delete: %v", err)
			}
			if len(resp.Responses) != 1 {
				t.Fatalf("ranged delete answered %d responses, want 1", len(resp.Responses))
			}
			if got := acct.Usage(lockTenantA); got != 80 {
				t.Fatalf("usage after the ranged delete = %d, want 80", got)
			}
			nested := nestedTxn(true, []service.Op{{Type: service.OpDelete, Key: []byte("nd/"), RangeEnd: []byte("nd0")}}, nil)
			resp, err = q.Execute(ctx, nil, []service.Op{nested}, nil)
			if err != nil {
				t.Fatalf("nested delete: %v", err)
			}
			if len(resp.Responses) != 1 || resp.Responses[0].Txn == nil || len(resp.Responses[0].Txn.Responses) != 1 {
				t.Fatalf("nested delete response = %+v, want one nested response", resp)
			}
			if got := acct.Usage(lockTenantA); got != 0 {
				t.Fatalf("usage after the nested delete = %d, want 0", got)
			}
		})
	}
}

// A branch that deletes a populated range and recreates one key in it is
// credited every value the delete removed, the recreated value staying
// charged; and a point delete whose key holds a zero byte does not hide a
// range delete whose bounds would join to the same bytes.
func TestQuotaTransactionService_DeleteCreditInOperationOrder(t *testing.T) {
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
			put := func(key string, n int) service.Op {
				return service.Op{Type: service.OpPut, Key: []byte(key), Value: make([]byte, n)}
			}
			if _, err := q.Execute(ctx, nil, []service.Op{put("ro/a", 40), put("ro/b", 40), put("ro/c", 40)}, nil); err != nil {
				t.Fatalf("put: %v", err)
			}
			branch := []service.Op{{Type: service.OpDelete, Key: []byte("ro/"), RangeEnd: []byte("ro0")}, put("ro/b", 7)}
			if _, err := q.Execute(ctx, nil, branch, nil); err != nil {
				t.Fatalf("delete and recreate: %v", err)
			}
			if got := acct.Usage(lockTenantA); got != 7 {
				t.Fatalf("usage after deleting the range and recreating one key = %d, want 7", got)
			}
			if _, err := q.Execute(ctx, nil, []service.Op{put("z\x00b", 10), put("z", 20), put("z\x01", 30)}, nil); err != nil {
				t.Fatalf("put: %v", err)
			}
			deletes := []service.Op{
				{Type: service.OpDelete, Key: []byte("z\x00b")},
				{Type: service.OpDelete, Key: []byte("z"), RangeEnd: []byte("z\x00b\x00")},
				{Type: service.OpDelete, Key: []byte("z"), RangeEnd: []byte("z\x02")},
			}
			if _, err := q.Execute(ctx, nil, deletes, nil); err != nil {
				t.Fatalf("binary deletes: %v", err)
			}
			if got := acct.Usage(lockTenantA); got != 7 {
				t.Fatalf("usage after the binary-bound deletes = %d, want 7", got)
			}
			testPointDeleteCredit(t, txn, true)
		})
	}
	t.Run("kv", func(t *testing.T) {
		host := backend.NewLocalBackend(engine.NewKVEngine(memory.NewStorage()))
		t.Cleanup(func() { _ = host.Close() })
		testPointDeleteCredit(t, service.NewTransactionService(host, shard.ShardKV), false)
	})
}

// testPointDeleteCredit checks over txn that a branch deleting one key twice,
// and one putting a key and then deleting it, credit each value they removed
// once. credits is false for a state machine that answers no read in a
// transaction: it applies the same branches and credits none of them, an
// over-count.
func testPointDeleteCredit(t *testing.T, txn service.TransactionServicer, credits bool) {
	t.Helper()
	acct, _ := newTestAccountant(t, nil)
	q := newQuotaTransactionService(txn, acct, lockTenantA, 1<<20)
	q.credit = true
	put := func(key string, n int) service.Op {
		return service.Op{Type: service.OpPut, Key: []byte(key), Value: make([]byte, n)}
	}
	del := func(key string) service.Op { return service.Op{Type: service.OpDelete, Key: []byte(key)} }
	// "pd/keep" stays charged throughout, so a value credited twice shows as
	// usage below it.
	usage := int64(0)
	for _, step := range []struct {
		name            string
		ops             []service.Op
		charged, credit int64
	}{
		{"put", []service.Op{put("pd/keep", 1000), put("pd/twice", 40)}, 1040, 0},
		{"delete one key twice", []service.Op{del("pd/twice"), del("pd/twice")}, 0, 40},
		{"put then delete one key", []service.Op{put("pd/brief", 30), del("pd/brief")}, 30, 30},
		{"put, delete and delete one key", []service.Op{put("pd/brief", 30), del("pd/brief"), del("pd/brief")}, 30, 30},
		{"delete an absent key", []service.Op{del("pd/twice"), del("pd/brief")}, 0, 0},
	} {
		resp, err := q.Execute(t.Context(), nil, step.ops, nil)
		if err != nil {
			t.Fatalf("%s: %v", step.name, err)
		}
		if len(resp.Responses) != len(step.ops) {
			t.Fatalf("%s: %d responses, want %d", step.name, len(resp.Responses), len(step.ops))
		}
		usage += step.charged
		if credits {
			usage -= step.credit
		}
		if got := acct.Usage(lockTenantA); got != usage {
			t.Fatalf("usage after %s = %d, want %d", step.name, got, usage)
		}
	}
}
