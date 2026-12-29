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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// entitledTenant is the one tenant with the replicated audit trail.
type entitledTenant string

func (e entitledTenant) ReplicatedAuditEnabled(_ context.Context, tenantID string) (bool, error) {
	return tenantID == string(e), nil
}

// A mutation of the served store is on the node's trail for every tenant, and
// answers the replicated audit query of the entitled one alone.
func TestBuildServedPrincipals_RecordsOnBothTrails(t *testing.T) {
	local, cluster := audit.NewRingBuffer(16), audit.NewRingBuffer(16)
	replicated := service.NewOptInAuditLogger(cluster, entitledTenant("acme"), false)
	served, err := buildServedPrincipals(&mgmtBootstrapResult{systemStore: kvstoretest.NewGuardedMemoryStore()}, nil, local, replicated)
	if err != nil {
		t.Fatal(err)
	}
	for _, tenantID := range []string{"acme", "globex"} {
		ctx := tenant.WithTenantID(context.Background(), tenantID)
		p, err := served.Store.Create(ctx, &serviceprincipal.CreateRequest{Name: "billing"})
		if err != nil {
			t.Fatalf("%s: create: %v", tenantID, err)
		}
		if _, err := served.Store.Disable(ctx, p.ID); err != nil {
			t.Fatalf("%s: disable: %v", tenantID, err)
		}
		if _, err := served.Store.Delete(ctx, p.ID); err != nil {
			t.Fatalf("%s: delete: %v", tenantID, err)
		}
	}
	for _, action := range []string{"service_principal.create", "service_principal.disable", "service_principal.delete"} {
		page, err := replicated.Query(context.Background(), audit.Filter{TenantID: "acme", Action: action})
		if err != nil || len(page.Events) != 1 {
			t.Errorf("replicated query of %s = %+v, %v, want one event", action, page, err)
		}
		for _, tenantID := range []string{"acme", "globex"} {
			if n := countEvents(local, tenantID, action); n != 1 {
				t.Errorf("node trail holds %d %s events of %s, want 1", n, action, tenantID)
			}
		}
		if n := countEvents(cluster, "globex", action); n != 0 {
			t.Errorf("replicated trail holds %d %s events of a tenant not entitled to it", n, action)
		}
	}
}

func countEvents(log *audit.RingBuffer, tenantID, action string) int {
	n := 0
	for _, ev := range log.Snapshot() {
		if ev.TenantID == tenantID && ev.Action == action {
			n++
		}
	}
	return n
}
