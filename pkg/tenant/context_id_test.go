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

package tenant

import (
	"context"
	"testing"
)

// TestIDFromContextRoundTrip verifies that IDFromContext returns the tenant
// ID bound by WithTenantID with ok=true.
func TestIDFromContextRoundTrip(t *testing.T) {
	ctx := WithTenantID(context.Background(), "acme")

	id, ok := IDFromContext(ctx)
	if !ok {
		t.Fatal("IDFromContext ok = false, want true")
	}
	if id != "acme" {
		t.Errorf("IDFromContext id = %q, want %q", id, "acme")
	}
}

// TestIDFromContextMissing verifies comma-ok semantics when no tenant is
// bound or the bound value is empty — no tenantid.System fallback.
func TestIDFromContextMissing(t *testing.T) {
	tests := []struct {
		name string
		ctx  context.Context
	}{
		{"unbound context", context.Background()},
		{"empty tenant ID bound", WithTenantID(context.Background(), "")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			id, ok := IDFromContext(tt.ctx)
			if ok {
				t.Errorf("IDFromContext ok = true, want false")
			}
			if id != "" {
				t.Errorf("IDFromContext id = %q, want empty", id)
			}
		})
	}
}
