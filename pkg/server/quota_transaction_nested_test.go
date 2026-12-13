package server

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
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
