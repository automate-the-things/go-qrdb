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
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestQuotaTransactionService_ConcurrentDeleteCreditsOnce pins, over a real
// transaction service, that transactions racing to delete the same key give
// its bytes back once: only the transaction that removed the key credits
// it, so usage stays equal to the bytes stored (#1716 review r3).
func TestQuotaTransactionService_ConcurrentDeleteCreditsOnce(t *testing.T) {
	const racers = 8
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
			key := []byte("race-delete")
			put := []service.Op{{Type: service.OpPut, Key: key, Value: make([]byte, 64)}}
			if _, err := q.Execute(ctx, nil, put, nil); err != nil {
				t.Fatalf("put: %v", err)
			}
			if got := acct.Usage(lockTenantA); got != 64 {
				t.Fatalf("usage after the put = %d, want 64", got)
			}
			del := []service.Op{{Type: service.OpDelete, Key: key}}
			start := make(chan struct{})
			var wg sync.WaitGroup
			errs := make(chan error, racers)
			for i := 0; i < racers; i++ {
				wg.Add(1)
				go func(withMode bool) {
					defer wg.Done()
					<-start
					var err error
					if withMode {
						_, err = q.ExecuteWithMode(ctx, nil, del, nil, 0)
					} else {
						_, err = q.Execute(ctx, nil, del, nil)
					}
					errs <- err
				}(i%2 == 1)
			}
			close(start)
			wg.Wait()
			close(errs)
			for err := range errs {
				if err != nil {
					t.Fatalf("delete: %v", err)
				}
			}
			if got := acct.Usage(lockTenantA); got != 0 {
				t.Fatalf("usage after %d racing deletes of one key = %d, want 0 (the bytes stored)", racers, got)
			}
			// Usage reads 0 even when pending went below it, so store the
			// key again: an over-credit shows as usage under its 64 bytes.
			if _, err := q.Execute(ctx, nil, put, nil); err != nil {
				t.Fatalf("put again: %v", err)
			}
			if got := acct.Usage(lockTenantA); got != 64 {
				t.Fatalf("usage after storing the key again = %d, want 64 (the bytes stored): a racing delete credited bytes it did not remove", got)
			}
			// The caller sees one answer per op it sent, not the get the
			// wrapper placed ahead of the delete.
			resp, err := q.Execute(ctx, nil, del, nil)
			if err != nil {
				t.Fatalf("delete: %v", err)
			}
			if len(resp.Responses) != len(del) {
				t.Fatalf("delete answered %d ops, want %d", len(resp.Responses), len(del))
			}
			if got := acct.Usage(lockTenantA); got != 0 {
				t.Fatalf("usage after deleting the key = %d, want 0", got)
			}
		})
	}
}

// readsRefusingTxn stores through a real transaction service but answers a
// transaction holding a read the way a shard that has not activated
// transaction-reads does: the real TransactionService's refusal.
type readsRefusingTxn struct {
	service.TransactionServicer
	refused service.TransactionServicer
}

func hasGet(ops ...[]service.Op) bool {
	for _, branch := range ops {
		for _, op := range branch {
			if op.Type == service.OpGet {
				return true
			}
		}
	}
	return false
}

// TestWithDeleteReads_RESTSingleKeyDeleteIsPriced pins that a single-key
// delete as the REST decoder builds it -- an omitted range_end becomes an
// empty, non-nil RangeEnd (pkg/api/rest jsonToOps) -- gets its pricing read,
// so its storage credit is not skipped. A real range delete gets none.
func TestWithDeleteReads_RESTSingleKeyDeleteIsPriced(t *testing.T) {
	ops, reads := withDeleteReads([]service.Op{
		{Type: service.OpDelete, Key: []byte("k"), RangeEnd: []byte("")},
	})
	if len(reads.gets) != 1 || !hasGet(ops) || ops[0].RangeEnd != nil {
		t.Fatalf("REST single-key delete: reads=%v ops=%v, want one single-key pricing get", reads, ops)
	}
	ops, reads = withDeleteReads([]service.Op{
		{Type: service.OpDelete, Key: []byte("a"), RangeEnd: []byte("b")},
	})
	if len(reads.gets) != 0 || hasGet(ops) {
		t.Fatalf("range delete: reads=%v ops=%v, want no pricing get", reads, ops)
	}
}

// TestTakeDeleteReads_TruncatedResponse pins that a response which ends
// before the last get withDeleteReads placed credits nothing, and that the
// answers to the gets it does hold, nested ones included, are still taken out
// of it: no answer the caller did not ask for is left in the reply.
func TestTakeDeleteReads_TruncatedResponse(t *testing.T) {
	del := func(key string) service.Op { return service.Op{Type: service.OpDelete, Key: []byte(key)} }
	read := func(key string, n int) service.OpResponse {
		return service.OpResponse{Kvs: []*service.KeyValue{{Key: []byte(key), Value: make([]byte, n)}}}
	}
	ops := []service.Op{
		del("a"),
		{Type: service.OpTxn, Txn: &service.TxnOp{Success: []service.Op{del("b")}}},
		del("c"),
	}
	full := func() []service.OpResponse {
		return []service.OpResponse{
			read("a", 10), {Deleted: 1},
			{Txn: &service.TransactionResponse{Succeeded: true, Responses: []service.OpResponse{read("b", 20), {Deleted: 2}}}},
			read("c", 40), {Deleted: 3},
		}
	}
	for name, tc := range map[string]struct {
		answers, kept int
		credit        int64
	}{
		"whole":                  {answers: 5, kept: 3, credit: 70},
		"ends before the get":    {answers: 3, kept: 2},
		"ends before the nested": {answers: 2, kept: 1},
		"empty":                  {},
	} {
		t.Run(name, func(t *testing.T) {
			placed, reads := withDeleteReads(ops)
			if len(placed) != len(full()) {
				t.Fatalf("withDeleteReads placed %d ops, want %d", len(placed), len(full()))
			}
			resp := &service.TransactionResponse{Succeeded: true, Responses: full()[:tc.answers]}
			if got := takeDeleteReads(resp, reads); got != tc.credit {
				t.Errorf("credit = %d, want %d", got, tc.credit)
			}
			if len(resp.Responses) != tc.kept {
				t.Errorf("%d answers left, want %d", len(resp.Responses), tc.kept)
			}
			left := resp.Responses
			for _, r := range resp.Responses {
				if r.Txn == nil {
					continue
				}
				if len(r.Txn.Responses) != 1 {
					t.Errorf("%d nested answers left, want 1", len(r.Txn.Responses))
				}
				left = append(left[:len(left):len(left)], r.Txn.Responses...)
			}
			for _, r := range left {
				if r.Kvs != nil {
					t.Errorf("the answer to a placed get of %q is left in the response", r.Kvs[0].Key)
				}
			}
		})
	}
}

func (r readsRefusingTxn) Execute(ctx context.Context, compares []service.Compare, successOps, failureOps []service.Op) (*service.TransactionResponse, error) {
	if hasGet(successOps, failureOps) {
		return r.refused.Execute(ctx, compares, successOps, failureOps)
	}
	return r.TransactionServicer.Execute(ctx, compares, successOps, failureOps)
}

// TestQuotaTransactionService_DeleteWithReadsInactive pins that a delete on
// a shard that cannot answer a transaction read still runs, sent without
// the wrapper's get, and credits nothing: an over-count, never a credit for
// bytes this transaction may not have removed.
func TestQuotaTransactionService_DeleteWithReadsInactive(t *testing.T) {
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
			inner := readsRefusingTxn{TransactionServicer: txn, refused: service.NewTransactionService(readsInactiveHost{}, 1)}
			q := newQuotaTransactionService(inner, acct, lockTenantA, 1<<20)
			q.credit = true
			ctx := t.Context()
			key := []byte("reads-inactive-delete")
			if _, err := q.Execute(ctx, nil, []service.Op{{Type: service.OpPut, Key: key, Value: make([]byte, 64)}}, nil); err != nil {
				t.Fatalf("put: %v", err)
			}
			resp, err := q.Execute(ctx, nil, []service.Op{{Type: service.OpDelete, Key: key}}, nil)
			if err != nil {
				t.Fatalf("delete: %v", err)
			}
			if !resp.Succeeded {
				t.Fatal("delete did not succeed")
			}
			if _, err := mvcc.GetRevision(ctx, string(key)); err == nil {
				t.Fatal("the key is still stored after the delete")
			}
			if got := acct.Usage(lockTenantA); got != 64 {
				t.Fatalf("usage after an uncredited delete = %d, want 64 (kept charged)", got)
			}
		})
	}
}

// A delete-only transaction of keys whose values together pass the
// transaction reply limit succeeds: the values the credit reads are not the
// caller's, so they must not fail it.
func TestQuotaTransactionService_DeleteOfLargeValuesPastReplyLimit(t *testing.T) {
	const (
		keys      = 6
		valueSize = 800 << 10 // six of them pass the 4 MiB reply limit
	)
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
			q := newQuotaTransactionService(txn, acct, lockTenantA, 1<<30)
			q.credit = true
			ctx := t.Context()
			var del []service.Op
			for i := range keys {
				key := []byte(fmt.Sprintf("large-delete-%d", i))
				if _, err := q.Execute(ctx, nil, []service.Op{{Type: service.OpPut, Key: key, Value: make([]byte, valueSize)}}, nil); err != nil {
					t.Fatalf("put %s: %v", key, err)
				}
				del = append(del, service.Op{Type: service.OpDelete, Key: key})
			}
			resp, err := q.Execute(ctx, nil, del, nil)
			if err != nil {
				t.Fatalf("delete-only transaction of %d large keys = %v, want success", keys, err)
			}
			if !resp.Succeeded || len(resp.Responses) != len(del) {
				t.Fatalf("delete answered succeeded=%v with %d ops, want true with %d", resp.Succeeded, len(resp.Responses), len(del))
			}
			for _, op := range del {
				if _, err := mvcc.GetRevision(ctx, string(op.Key)); err == nil {
					t.Fatalf("%s is still stored after the delete", op.Key)
				}
			}
			if got := acct.Usage(lockTenantA); got > keys*valueSize {
				t.Fatalf("usage after the delete = %d, more than the %d bytes stored", got, keys*valueSize)
			}
		})
	}
}
