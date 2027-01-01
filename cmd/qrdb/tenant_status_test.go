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

package main

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// --status moves the tenant; update, get and list all show the status.
func TestTenantUpdateCmd_StatusRoundTrip(t *testing.T) {
	svc := descriptiveTenants(t)
	out, err := executeTenantCmd(t, svc, "get", "acme")
	if err != nil || !strings.Contains(out, "Status:     active") {
		t.Fatalf("get of a new tenant = %v:\n%s\nwant Status: active", err, out)
	}
	out, err = executeTenantCmd(t, svc, "update", "acme", "--status", "suspended")
	if err != nil || !strings.Contains(out, "Status:     suspended") {
		t.Fatalf("update --status suspended = %v:\n%s", err, out)
	}
	got, err := svc.GetTenant(context.Background(), "acme")
	if err != nil || got.Status != tenant.StatusSuspended {
		t.Fatalf("stored status = %q, %v; want suspended", got.Status, err)
	}
	out, err = executeTenantCmd(t, svc, "list")
	if err != nil || !strings.Contains(out, "STATUS") || !strings.Contains(out, "suspended") {
		t.Fatalf("list = %v:\n%s\nwant a STATUS column showing suspended", err, out)
	}
	if _, err := executeTenantCmd(t, svc, "update", "acme", "--status", "active"); err != nil {
		t.Fatalf("update --status active: %v", err)
	}
	if got, _ := svc.GetTenant(context.Background(), "acme"); got.Status != tenant.StatusActive {
		t.Fatalf("reactivated status = %q", got.Status)
	}
}

// Without --status the status is unchanged; an unknown status and a refused
// transition reach the caller as the service's typed errors and store nothing.
func TestTenantUpdateCmd_StatusAbsentAndRefused(t *testing.T) {
	svc := descriptiveTenants(t)
	if _, err := executeTenantCmd(t, svc, "update", "acme", "--status", "disabled"); err != nil {
		t.Fatal(err)
	}
	if _, err := executeTenantCmd(t, svc, "update", "acme", "--description", "d"); err != nil {
		t.Fatal(err)
	}
	if got, _ := svc.GetTenant(context.Background(), "acme"); got.Status != tenant.StatusDisabled {
		t.Fatalf("update without --status changed it: %q", got.Status)
	}
	_, err := executeTenantCmd(t, svc, "update", "acme", "--status", "paused")
	var ie *tenant.InvalidStatusError
	if !errors.As(err, &ie) {
		t.Fatalf("--status paused = %v; want *tenant.InvalidStatusError", err)
	}
	_, err = executeTenantCmd(t, svc, "update", "acme", "--status", "suspended")
	var te *tenant.StatusTransitionError
	if !errors.As(err, &te) {
		t.Fatalf("disabled -> suspended = %v; want *tenant.StatusTransitionError", err)
	}
	if got, _ := svc.GetTenant(context.Background(), "acme"); got.Status != tenant.StatusDisabled {
		t.Fatalf("refused update was stored: %q", got.Status)
	}
}
