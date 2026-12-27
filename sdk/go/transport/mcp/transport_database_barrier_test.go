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

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestMCP_UpdateDatabaseBarrier_NilBarrierIsRefused pins that a request with
// no barrier configuration is refused before the call: the tool reads an
// absent "enabled" as false, so sending it would disable the barrier.
func TestMCP_UpdateDatabaseBarrier_NilBarrierIsRefused(t *testing.T) {
	tr, cleanup := connectStubInProcess(t, map[string]string{"qrdb_database_update_barrier": `{"name":"app"}`})
	defer cleanup()
	_, err := tr.UpdateDatabaseBarrier(context.Background(), transport.UpdateDatabaseBarrierRequest{Name: "app"})
	var nre *nilRequestError
	if !errors.As(err, &nre) {
		t.Fatalf("UpdateDatabaseBarrier with no barrier = %v, want a nilRequestError", err)
	}
}
