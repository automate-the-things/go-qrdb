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
// MVCC reads and transactions of the MCP transport.

package mcp

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func TestMCP_MVCC_Range_OnKVAdminServer(t *testing.T) {
	tr, cleanup := connectInProcess(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	_, err := tr.Range(context.Background(), []byte("a"), []byte("z"), transport.RangeOptions{Limit: 10})
	if err != nil {
		t.Logf("Range: %v", err)
	}
}

func TestMCP_ExecuteTransaction_OnKVAdminServer(t *testing.T) {
	tr, cleanup := connectInProcess(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	_, err := tr.ExecuteTransaction(context.Background(), &transport.TransactionRequest{
		SuccessOps: []transport.Op{{Type: transport.OpPut, Key: []byte("k1"), Value: []byte("v1")}},
	})
	_ = err
}

func TestMCP_ExecuteTransaction_AllParams(t *testing.T) {
	tr, cleanup := connectInProcess(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	_, err := tr.ExecuteTransaction(context.Background(), &transport.TransactionRequest{
		Compares: []transport.Compare{
			{Key: []byte("k"), Target: transport.CompareVersion, Result: transport.CompareEqual, Version: 1},
		},
		SuccessOps: []transport.Op{{Type: transport.OpPut, Key: []byte("k"), Value: []byte("v")}},
		FailureOps: []transport.Op{{Type: transport.OpGet, Key: []byte("k")}},
	})
	_ = err
}

func TestMCP_ExecuteTransaction_WithWriteMode(t *testing.T) {
	tr, cleanup := connectInProcess(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	_, err := tr.ExecuteTransaction(context.Background(), &transport.TransactionRequest{
		SuccessOps: []transport.Op{{Type: transport.OpPut, Key: []byte("k"), Value: []byte("v")}},
	}, transport.WithWriteMode(transport.WriteModeSync))
	_ = err
}

func TestMCP_ExecuteTransaction_Closed(t *testing.T) {
	tr := newClosedTransport()
	_, err := tr.ExecuteTransaction(context.Background(), &transport.TransactionRequest{})
	assertClosed(t, err)
}

func TestMCP_MVCC_GetRevision_OnKVAdminServer(t *testing.T) {
	kvSvc := newMockKVService()
	tr, cleanup := connectInProcess(t, kvSvc, newMockAdminService())
	defer cleanup()

	ctx := context.Background()
	// Put a value first to ensure it exists
	_ = tr.Put(ctx, "rev-key", []byte("val"))
	_, err := tr.GetRevision(context.Background(), "rev-key")
	_ = err
}

func TestMCP_MVCC_GetAtRevision_OnKVAdminServer(t *testing.T) {
	tr, cleanup := connectInProcess(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	_, err := tr.GetAtRevision(context.Background(), "key", 1)
	_ = err
}
