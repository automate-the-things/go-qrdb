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
	"testing"
	"time"
)

type migrationMarkerKey struct{}

// The migration runs on the request context without its cancellation
// (context.WithoutCancel), as on every transport: it outlives the request,
// and it carries the request's values -- the caller's identity and tenant.
// context.Background() would carry neither.
func TestHandleBarrierEnableEncryption_MCP_MigrationKeepsTheRequestValues(t *testing.T) {
	mig := &captureMCPMigrator{ch: make(chan mcpMigrateCall, 1)}
	handler := handleBarrierEnableEncryption(mig, allowAllTenantScope)
	req := buildCallToolRequest(t, "qrdb_barrier_enable_encryption", map[string]any{
		"strategy": "passphrase", "mechanism": "swap", "passphrase": "pw",
	})
	ctx, cancel := context.WithCancel(context.WithValue(context.Background(), migrationMarkerKey{}, "request"))
	if _, err := handler(ctx, req); err != nil {
		t.Fatalf("handler: %v", err)
	}
	cancel()
	select {
	case call := <-mig.ch:
		if call.ctx.Value(migrationMarkerKey{}) != "request" {
			t.Fatal("the migration context lost the request's values")
		}
		if call.ctx.Err() != nil {
			t.Fatalf("the migration context was cancelled with the request: %v", call.ctx.Err())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("migrator never invoked")
	}
}
