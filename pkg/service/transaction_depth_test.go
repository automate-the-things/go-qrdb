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

package service

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// noProposeHost is a Host whose every method panics: a test that reaches
// the host has proposed.
type noProposeHost struct{ Host }

// nestTxnOps nests a put levels transactions deep.
func nestTxnOps(levels int) []Op {
	ops := []Op{{Type: OpPut, Key: []byte("k"), Value: []byte("v")}}
	for range levels {
		ops = []Op{{Type: OpTxn, Txn: &TxnOp{Success: ops}}}
	}
	return ops
}

// TestTransactionService_RefusesOverDepthBeforeProposal proves that a
// transaction nesting deeper than protocol.MaxTxnDepth, in either branch, is
// refused with *transactionDepthError inside *EncodeRequestError and never
// reaches the host, so the apply-time decoder never sees it.
func TestTransactionService_RefusesOverDepthBeforeProposal(t *testing.T) {
	svc := NewTransactionService(noProposeHost{}, 1)
	over := nestTxnOps(protocol.MaxTxnDepth + 1)
	for name, branches := range map[string][2][]Op{"success": {over, nil}, "failure": {nil, over}} {
		_, err := svc.Execute(context.Background(), nil, branches[0], branches[1])
		var encode *EncodeRequestError
		var depth *transactionDepthError
		if !errors.As(err, &encode) || !errors.As(err, &depth) || depth.Depth != protocol.MaxTxnDepth+1 || depth.Max != protocol.MaxTxnDepth {
			t.Fatalf("%s: Execute = %v, want *transactionDepthError(%d) in *EncodeRequestError", name, err, protocol.MaxTxnDepth+1)
		}
		if _, err := svc.ExecuteWithMode(context.Background(), nil, branches[0], branches[1], writemode.Mode(0)); !errors.As(err, &depth) {
			t.Fatalf("%s: ExecuteWithMode = %v, want *transactionDepthError", name, err)
		}
	}
}

// TestTxnDepth pins the count: the boundary is accepted, a far deeper request
// is counted only to one past the bound.
func TestTxnDepth(t *testing.T) {
	if d := txnDepth(nestTxnOps(0)); d != 0 {
		t.Fatalf("no nesting: depth %d", d)
	}
	if d := txnDepth(nil, nestTxnOps(protocol.MaxTxnDepth)); d != protocol.MaxTxnDepth {
		t.Fatalf("boundary: depth %d, want %d", d, protocol.MaxTxnDepth)
	}
	if d := txnDepth(nestTxnOps(10 * protocol.MaxTxnDepth)); d != protocol.MaxTxnDepth+1 {
		t.Fatalf("far deeper: depth %d, want %d", d, protocol.MaxTxnDepth+1)
	}
	if (&transactionDepthError{Depth: 33, Max: 32}).Error() == "" {
		t.Fatal("empty error text")
	}
}
