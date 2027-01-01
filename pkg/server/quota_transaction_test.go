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
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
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

// The puts of a nested transaction are charged as top-level puts are: the
// larger nested branch is reserved, a put past the quota is refused before
// anything is stored, and the usage settles to the nested branch that ran.
func TestQuotaTransactionService_NestedTxnPutsCharged(t *testing.T) {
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
			ctx := t.Context()
			absent := service.Compare{Key: []byte("nested-guard"), Target: service.CompareVersion, Result: service.CompareEqual, Version: 0}
			present := service.Compare{Key: []byte("nested-guard"), Target: service.CompareVersion, Result: service.CompareGreater, Version: 0}
			nested := func(cmp service.Compare, key string, then, els int) []service.Op {
				return []service.Op{{Type: service.OpTxn, Txn: &service.TxnOp{
					Compares: []service.Compare{cmp},
					Success:  []service.Op{{Type: service.OpPut, Key: []byte(key + "-then"), Value: make([]byte, then)}},
					Failure:  []service.Op{{Type: service.OpPut, Key: []byte(key + "-else"), Value: make([]byte, els)}},
				}}}
			}

			acct, _ := newTestAccountant(t, nil)
			q := newQuotaTransactionService(txn, acct, lockTenantA, 100)
			if _, err := q.Execute(ctx, nil, nested(absent, "over", 160, 8), nil); err == nil {
				t.Fatal("a nested put past the quota was not refused")
			}
			if _, err := mvcc.GetRevision(ctx, "over-then"); err == nil {
				t.Fatal("the refused nested put was stored")
			}
			if got := acct.Usage(lockTenantA); got != 0 {
				t.Fatalf("usage after the refusal = %d, want 0", got)
			}

			for _, tc := range []struct {
				name string
				cmp  service.Compare
				want int64
			}{{"then", absent, 64}, {"else", present, 32}} {
				acct, _ := newTestAccountant(t, nil)
				q := newQuotaTransactionService(txn, acct, lockTenantA, 1000)
				resp, err := q.Execute(ctx, nil, nested(tc.cmp, "ran-"+tc.name, 64, 32), nil)
				if err != nil {
					t.Fatalf("%s: %v", tc.name, err)
				}
				if !resp.Succeeded || len(resp.Responses) != 1 || resp.Responses[0].Txn == nil {
					t.Fatalf("%s: the nested transaction did not answer", tc.name)
				}
				if got := acct.Usage(lockTenantA); got != tc.want {
					t.Fatalf("%s: usage = %d, want %d (the nested branch that ran)", tc.name, got, tc.want)
				}
			}
		})
	}
}

// A transaction the apply refuses for the bytes it would store gives its whole
// reservation back, and one that keeps values takes a tenant past its quota by
// no more than service.MaxTxnStoredBytes.
func TestQuotaTransactionService_KeptValuesPastTheApplyLimit(t *testing.T) {
	const mib = 1 << 20
	for name, build := range lockScenes {
		t.Run(name, func(t *testing.T) {
			txn, err := build(t).registry.TransactionService(lockTenantA, lockTestDB)
			if err != nil {
				t.Fatalf("TransactionService: %v", err)
			}
			ctx := t.Context()
			acct, _ := newTestAccountant(t, nil)
			const limit = 9*mib + 100
			q := newQuotaTransactionService(txn, acct, lockTenantA, limit)
			var keep []service.Op
			for i := range 9 {
				key := []byte{'k', byte('0' + i)}
				if _, err := q.Execute(ctx, nil, []service.Op{{Type: service.OpPut, Key: key, Value: make([]byte, mib)}}, nil); err != nil {
					t.Fatalf("put %s: %v", key, err)
				}
				keep = append(keep, service.Op{Type: service.OpPut, Key: key, KeepValue: true})
			}
			before := acct.Usage(lockTenantA)
			over := append([]service.Op{{Type: service.OpPut, Key: []byte("beside"), Value: make([]byte, 50)}}, keep...)
			var refused *service.TxnApplyLimitError
			if _, err := q.Execute(ctx, nil, over, nil); !errors.As(err, &refused) {
				t.Fatalf("keeping 9 MiB: %v, want a TxnApplyLimitError", err)
			}
			if got := acct.Usage(lockTenantA); got != before {
				t.Fatalf("usage after the refusal = %d, want %d", got, before)
			}
			if _, err := q.Execute(ctx, nil, keep[:7], nil); err != nil {
				t.Fatalf("keeping 7 MiB: %v", err)
			}
			got := acct.Usage(lockTenantA)
			if got != before+7*mib || got-limit > service.MaxTxnStoredBytes {
				t.Fatalf("usage after keeping 7 MiB = %d, want %d, at most %d past the quota", got, before+7*mib, service.MaxTxnStoredBytes)
			}
		})
	}
}

// TestQuotaTransactionService_KeptValueCharged: a put keeping its key's value
// is charged the bytes it stored once it applied, past the limit if it must
// be, and a tenant already at its limit is refused before anything is stored.
func TestQuotaTransactionService_KeptValueCharged(t *testing.T) {
	for name, build := range lockScenes {
		t.Run(name, func(t *testing.T) {
			txn, err := build(t).registry.TransactionService(lockTenantA, lockTestDB)
			if err != nil {
				t.Fatalf("TransactionService: %v", err)
			}
			ctx := t.Context()
			acct, _ := newTestAccountant(t, nil)
			q := newQuotaTransactionService(txn, acct, lockTenantA, 100)
			execute := func(op service.Op) (*service.TransactionResponse, error) {
				return q.Execute(ctx, nil, []service.Op{op}, nil)
			}
			if _, err := execute(service.Op{Type: service.OpPut, Key: []byte("k"), Value: make([]byte, 60)}); err != nil {
				t.Fatalf("put: %v", err)
			}
			keep := service.Op{Type: service.OpPut, Key: []byte("k"), KeepValue: true}
			if _, err := execute(service.Op{Type: service.OpPut, Key: []byte("absent"), KeepValue: true}); err == nil {
				t.Fatal("a put keeping an absent key's value was not refused")
			}
			if got := acct.Usage(lockTenantA); got != 60 {
				t.Fatalf("usage after a refused kept put = %d, want 60", got)
			}
			resp, err := execute(keep)
			if err != nil {
				t.Fatalf("kept put: %v", err)
			}
			if got := acct.Usage(lockTenantA); got != 120 {
				t.Fatalf("usage after the kept put = %d, want 120", got)
			}
			var exceeded *quota.ExceededError
			if _, err := execute(keep); !errors.As(err, &exceeded) {
				t.Fatalf("kept put of a tenant past its limit: %v, want an ExceededError", err)
			}
			if got := acct.Usage(lockTenantA); got != 120 {
				t.Fatalf("usage after the refusal = %d, want 120", got)
			}
			if resp.Responses[0].KeptBytes != 60 {
				t.Fatalf("kept bytes = %d, want 60", resp.Responses[0].KeptBytes)
			}
		})
	}
}
