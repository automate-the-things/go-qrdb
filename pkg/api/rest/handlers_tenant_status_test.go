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

package rest

import (
	"net/http"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// The update request carries status, the read returns it, and an absent
// status leaves it unchanged.
func TestHandleUpdateTenant_StatusRoundTrip(t *testing.T) {
	srv := descriptiveRESTServer(t)
	if got := restTenantGet(t, srv).Status; got != tenant.StatusActive {
		t.Fatalf("new tenant status = %q; want active", got)
	}
	for _, want := range []tenant.Status{tenant.StatusSuspended, tenant.StatusDisabled, tenant.StatusActive} {
		rec := restTenantCall(srv, http.MethodPut, `{"status":"`+string(want)+`"}`)
		assertStatus(t, rec, http.StatusOK)
		var resp tenantResponse
		decodeJSON(t, rec, &resp)
		if resp.Status != want {
			t.Fatalf("update to %s answered %q", want, resp.Status)
		}
		if got := restTenantGet(t, srv).Status; got != want {
			t.Fatalf("read after %s = %q", want, got)
		}
	}
	assertStatus(t, restTenantCall(srv, http.MethodPut, `{"status":"suspended"}`), http.StatusOK)
	assertStatus(t, restTenantCall(srv, http.MethodPut, `{"description":"d"}`), http.StatusOK)
	if got := restTenantGet(t, srv).Status; got != tenant.StatusSuspended {
		t.Fatalf("absent status changed it: %q", got)
	}
}

// An unknown status is 400; a transition the table does not allow is 409.
// Neither is stored.
func TestHandleUpdateTenant_StatusRefusals(t *testing.T) {
	srv := descriptiveRESTServer(t)
	if rec := restTenantCall(srv, http.MethodPut, `{"status":"paused"}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("unknown status: %d; want 400 (%s)", rec.Code, rec.Body.String())
	}
	assertStatus(t, restTenantCall(srv, http.MethodPut, `{"status":"disabled"}`), http.StatusOK)
	if rec := restTenantCall(srv, http.MethodPut, `{"status":"suspended"}`); rec.Code != http.StatusConflict {
		t.Fatalf("disabled -> suspended: %d; want 409 (%s)", rec.Code, rec.Body.String())
	}
	if got := restTenantGet(t, srv).Status; got != tenant.StatusDisabled {
		t.Fatalf("refused transition was stored: %q", got)
	}
}
