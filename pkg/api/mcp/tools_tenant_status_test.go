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
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/errclass"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// The update tool carries status, the read returns it, and an absent status
// leaves it unchanged.
func TestHandleTenantUpdate_StatusRoundTrip(t *testing.T) {
	svc := descriptiveMCPTenants(t)
	if got := mcpTenantGet(t, svc).Status; got != tenant.StatusActive {
		t.Fatalf("new tenant status = %q; want active", got)
	}
	for _, want := range []tenant.Status{tenant.StatusSuspended, tenant.StatusDisabled, tenant.StatusActive} {
		if err := mcpTenantUpdate(t, svc, map[string]any{"status": string(want)}); err != nil {
			t.Fatalf("update to %s: %v", want, err)
		}
		if got := mcpTenantGet(t, svc).Status; got != want {
			t.Fatalf("read after %s = %q", want, got)
		}
	}
	if err := mcpTenantUpdate(t, svc, map[string]any{"status": "suspended"}); err != nil {
		t.Fatal(err)
	}
	if err := mcpTenantUpdate(t, svc, map[string]any{"description": "d"}); err != nil {
		t.Fatal(err)
	}
	if got := mcpTenantGet(t, svc).Status; got != tenant.StatusSuspended {
		t.Fatalf("absent status changed it: %q", got)
	}
}

// An unknown status is InvalidArgument; a transition the table does not allow
// is FailedPrecondition; a status that is not a string is a tool error.
// None is stored.
func TestHandleTenantUpdate_StatusRefusals(t *testing.T) {
	svc := descriptiveMCPTenants(t)
	err := mcpTenantUpdate(t, svc, map[string]any{"status": "paused"})
	var ie *tenant.InvalidStatusError
	if !errors.As(err, &ie) || errclass.Classify(err) != errclass.InvalidArgument {
		t.Fatalf("unknown status = %v; want an InvalidArgument *tenant.InvalidStatusError", err)
	}
	if err := mcpTenantUpdate(t, svc, map[string]any{"status": "disabled"}); err != nil {
		t.Fatal(err)
	}
	err = mcpTenantUpdate(t, svc, map[string]any{"status": "suspended"})
	var te *tenant.StatusTransitionError
	if !errors.As(err, &te) || errclass.Classify(err) != errclass.FailedPrecondition {
		t.Fatalf("disabled -> suspended = %v; want a FailedPrecondition *tenant.StatusTransitionError", err)
	}
	result, err := handleTenantUpdate(svc, nil)(context.Background(),
		buildCallToolRequest(t, "qrdb_tenant_update", map[string]any{"id": "acme", "status": 3}))
	if err != nil || !result.IsError || !strings.Contains(resultText(t, result), "status") {
		t.Fatalf("non-string status = %v, %v; want a tool error naming status", result, err)
	}
	if got := mcpTenantGet(t, svc).Status; got != tenant.StatusDisabled {
		t.Fatalf("refused update was stored: %q", got)
	}
}
