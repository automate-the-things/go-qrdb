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

package service_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// A transaction whose command cannot fit in one log entry is refused before
// anything is proposed, however its bytes are spread.
func TestTransactionService_RefusesACommandLargerThanAnEntry(t *testing.T) {
	big := make([]byte, service.MaxTransactionCommandBytes/2)
	put := func(key string) service.Op { return service.Op{Type: service.OpPut, Key: []byte(key), Value: big} }
	small := make([]service.Op, service.MaxTransactionCommandBytes/25+1)
	for i := range small {
		small[i] = service.Op{Type: service.OpTxn, Txn: &service.TxnOp{}}
	}
	for name, tc := range map[string]struct {
		compares         []service.Compare
		success, failure []service.Op
	}{
		"both branches":     {success: []service.Op{put("a")}, failure: []service.Op{put("b")}},
		"compare":           {compares: []service.Compare{{Key: []byte("a"), Value: big}}, success: []service.Op{put("a")}},
		"nested":            {success: []service.Op{put("a"), {Type: service.OpTxn, Txn: &service.TxnOp{Failure: []service.Op{put("b")}}}}},
		"ops without bytes": {success: small},
	} {
		txn, host := newEngineTxn(t)
		for method, run := range map[string]func() (*service.TransactionResponse, error){
			"Execute": func() (*service.TransactionResponse, error) {
				return txn.Execute(context.Background(), tc.compares, tc.success, tc.failure)
			},
			"ExecuteWithMode": func() (*service.TransactionResponse, error) {
				return txn.ExecuteWithMode(context.Background(), tc.compares, tc.success, tc.failure, writemode.Sync)
			},
		} {
			_, err := run()
			var tooLarge *service.TransactionTooLargeError
			if !errors.As(err, &tooLarge) || tooLarge.Max != service.MaxTransactionCommandBytes || !errors.Is(err, service.ErrNotStored) {
				t.Errorf("%s: %s = %v, want a TransactionTooLargeError", name, method, err)
			}
		}
		if host.proposals != 0 {
			t.Errorf("%s: %d proposals, want none", name, host.proposals)
		}
	}
}

// Keeping more value bytes than one entry stores comes back typed, and stores
// nothing.
func TestTransactionService_KeptBytesPastTheLimitAreTyped(t *testing.T) {
	txn, _ := newEngineTxn(t)
	ctx := context.Background()
	const values = 3
	var keep []service.Op
	for i := range values {
		key := []byte{'k', byte('0' + i)}
		if _, err := txn.Execute(ctx, nil, []service.Op{{Type: service.OpPut, Key: key, Value: make([]byte, 3<<20)}}, nil); err != nil {
			t.Fatalf("put: %v", err)
		}
		keep = append(keep, service.Op{Type: service.OpPut, Key: key, KeepValue: true})
	}
	_, err := txn.Execute(ctx, nil, append([]service.Op{{Type: service.OpPut, Key: []byte("beside"), Value: []byte("b")}}, keep...), nil)
	var limit *service.TxnApplyLimitError
	if !errors.As(err, &limit) || limit.Limit != service.MaxTxnStoredBytes || limit.Need <= limit.Limit || !errors.Is(err, service.ErrNotStored) {
		t.Fatalf("err = %v, want a TxnApplyLimitError past %d", err, service.MaxTxnStoredBytes)
	}
	resp, err := txn.Execute(ctx, []service.Compare{{Key: []byte("beside"), Target: service.CompareVersion, Result: service.CompareEqual}}, nil, nil)
	if err != nil || !resp.Succeeded {
		t.Fatalf("the refused transaction stored beside: %+v, %v", resp, err)
	}
}
