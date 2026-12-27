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

package mcp

import (
	"context"
	"errors"
	"testing"

	mcpapi "github.com/jeremyhahn/go-qrdb/pkg/api/mcp"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestExecuteTransaction_NoTransactionServiceIsCapabilityRefusal pins that a
// server built without WithTransaction, which registers no qrdb_tx_execute
// tool, is reported as a capability refusal, so a guarded batch over it is
// refused as an unsupported atomic write (#2568).
func TestExecuteTransaction_NoTransactionServiceIsCapabilityRefusal(t *testing.T) {
	srv := mcpapi.NewServer(newMockKVService(), newMockAdminService(), ":0")
	tr, err := NewInProcess(srv.MCPServer())
	if err != nil {
		t.Fatalf("NewInProcess: %v", err)
	}
	if err := tr.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = tr.Close() })

	_, err = tr.ExecuteTransaction(context.Background(), &transport.TransactionRequest{
		SuccessOps: []transport.Op{{Type: transport.OpPut, Key: []byte("k"), Value: []byte("v")}},
	})
	var unsupported *transport.CapabilityUnsupportedError
	if !errors.As(err, &unsupported) {
		t.Fatalf("ExecuteTransaction = %v (%T), want *transport.CapabilityUnsupportedError", err, err)
	}
}

// TestExecuteTransaction_NonUTF8KeyRefusedBeforeDispatch pins that a compare
// or op key that is not valid UTF-8 is refused before the tool call: the
// key travels as a JSON string, which would turn its invalid bytes into
// U+FFFD and so name another record (#2568).
func TestExecuteTransaction_NonUTF8KeyRefusedBeforeDispatch(t *testing.T) {
	bin := []byte{'k', 0xff, 0xfe}
	cases := map[string]*transport.TransactionRequest{
		"compare key": {
			Compares:   []transport.Compare{{Key: bin, Target: transport.CompareVersion, Result: transport.CompareEqual}},
			SuccessOps: []transport.Op{{Type: transport.OpPut, Key: []byte("k"), Value: []byte("v")}},
		},
		"success op key": {
			SuccessOps: []transport.Op{{Type: transport.OpPut, Key: bin, Value: []byte("v")}},
		},
		"failure op key": {
			Compares:   []transport.Compare{{Key: []byte("k"), Target: transport.CompareVersion, Result: transport.CompareEqual}},
			FailureOps: []transport.Op{{Type: transport.OpPut, Key: bin, Value: []byte("v")}},
		},
	}
	for name, req := range cases {
		t.Run(name, func(t *testing.T) {
			svc := newMockTxSvc()
			tr, cleanup := connectTxInProcess(t, svc)
			defer cleanup()

			_, err := tr.ExecuteTransaction(context.Background(), req)
			var unsupported *transport.CapabilityUnsupportedError
			if !errors.As(err, &unsupported) {
				t.Fatalf("ExecuteTransaction = %v (%T), want *transport.CapabilityUnsupportedError", err, err)
			}
			svc.mu.Lock()
			defer svc.mu.Unlock()
			if svc.lastCompares != nil || svc.lastSuccess != nil || svc.lastFailure != nil {
				t.Fatalf("the transaction service received compares %v, success %v, failure %v; want no call", svc.lastCompares, svc.lastSuccess, svc.lastFailure)
			}
		})
	}
}
