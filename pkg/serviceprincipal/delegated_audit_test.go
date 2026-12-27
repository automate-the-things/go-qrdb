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

package serviceprincipal_test

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/delegation"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TestAuditOfADelegatedCallNamesThePrincipal lists as a principal of the system
// tenant acting in acme, which holds another principal of that name.
func TestAuditOfADelegatedCallNamesThePrincipal(t *testing.T) {
	plain, err := serviceprincipal.NewStore(kvstoretest.NewGuardedMemoryStore())
	if err != nil {
		t.Fatal(err)
	}
	create := func(tenantID string) *serviceprincipal.ServicePrincipal {
		t.Helper()
		p, err := plain.Create(tenant.WithTenantID(context.Background(), tenantID), &serviceprincipal.CreateRequest{Name: "billing"})
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	create("acme")
	principal := create("system")
	trail := audit.NewRingBuffer(8)
	caller := authtest.NewDelegation(t, delegation.Grant{Tenant: "acme", Principal: "billing", Scope: []string{"kv:read"}}).Identity(t)
	ctx := auth.WithIdentity(tenant.WithTenantID(context.Background(), "acme"), caller)
	if _, err := serviceprincipal.WithAudit(plain, trail).List(ctx, &serviceprincipal.ListRequest{}); err != nil {
		t.Fatal(err)
	}
	page, err := trail.Query(ctx, audit.Filter{TenantID: "acme"})
	if err != nil || len(page.Events) != 1 {
		t.Fatalf("trail = %+v, %v, want one event", page, err)
	}
	if got := page.Events[0].Attributes; got["actor_tenant"] != "system" || got["actor_id"] != principal.ID {
		t.Fatalf("attributes = %v, want principal %s of system", got, principal.ID)
	}
}
