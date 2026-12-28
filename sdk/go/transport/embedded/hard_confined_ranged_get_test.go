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

package embedded

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestEmbeddedTx_RangedGetOfTheConfinedKeyIsRefused sends a get of the
// confined cluster CA record with the range end "!" through the embedded
// transport. The interval [key, "!") overlaps no confined namespace, so a
// guard reading the range end as a range would pass it while an executor
// dropping the range end would read the confined key; the request must be
// refused with a typed error and reach no servicer.
func TestEmbeddedTx_RangedGetOfTheConfinedKeyIsRefused(t *testing.T) {
	reached := false
	tr := newExtTransport(t, WithTransactionService(&mockTxService{
		executeFn: func(context.Context, []service.Compare, []service.Op, []service.Op) (*service.TransactionResponse, error) {
			reached = true
			return &service.TransactionResponse{Succeeded: true}, nil
		},
		executeWithModeFn: func(context.Context, []service.Compare, []service.Op, []service.Op, writemode.Mode) (*service.TransactionResponse, error) {
			reached = true
			return &service.TransactionResponse{Succeeded: true}, nil
		},
	}))

	for name, req := range map[string]*transport.TransactionRequest{
		"success branch": {SuccessOps: []transport.Op{{Type: transport.OpGet, Key: []byte("__sys:cluster_ca/material"), RangeEnd: []byte("!")}}},
		"failure branch": {FailureOps: []transport.Op{{Type: transport.OpGet, Key: []byte("__sys:cluster_ca/material"), RangeEnd: []byte("!")}}},
	} {
		t.Run(name, func(t *testing.T) {
			resp, err := tr.ExecuteTransaction(context.Background(), req)
			var rangedGet *service.TransactionGetRangeEndError
			if !errors.As(err, &rangedGet) {
				t.Fatalf("ExecuteTransaction = (%+v, %v), want a TransactionGetRangeEndError", resp, err)
			}
			if resp != nil {
				t.Fatalf("response = %+v, want none: nothing may be read", resp)
			}
			if reached {
				t.Fatal("the ranged get reached the transaction servicer")
			}
		})
	}
}
