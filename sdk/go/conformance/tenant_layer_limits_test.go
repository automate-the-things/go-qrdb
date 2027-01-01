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

package conformance

import (
	"maps"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/sdk/go/node"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// layerLimitsPerms is what the suite's caller holds: the two updates, the
// reads, and the capability report the client reads before it sends.
var layerLimitsPerms = []permission.Permission{
	permission.TenantsRead, permission.TenantsReadCross,
	permission.TenantsSetQuotas, permission.TenantsSetEntitlements,
	permission.AdminCapabilities,
}

// TestTenantLayerLimitsConformance: on every transport one tenant record holds
// the limits and entitlements of two layers beside the database's own, by
// dimension name, and reads back as written. 0, -1 and a name the node does not
// know come back unchanged, and the unknown names are listed as not enforced.
// An update leaves the names it does not carry as they are.
func TestTenantLayerLimitsConformance(t *testing.T) {
	const id = "acme"
	known := []quota.Dimension{
		{Name: "media.max_streams", Unit: "streams", Kind: quota.DimensionQuota},
		{Name: "media.recording", Kind: quota.DimensionSwitch},
	}
	limits := map[string]int64{"media.max_streams": 12, "pubsub.max_topics": 0, "pubsub.max_subscribers": -1}
	grants := map[string]transport.TenantEntitlementValue{
		"media.recording": {Granted: true},
		"pubsub.codecs":   {Names: []string{"opus", "av1"}},
	}

	for _, tk := range userNotFoundTransports {
		t.Run(string(tk), func(t *testing.T) {
			c := bootSeededCell(t, tk, func(n *node.Node) {
				wireDimensions(t, n.Services().Tenant, "media", known...)
			}, layerLimitsPerms...)
			if _, err := c.node.Services().Tenant.CreateTenant(boundedCtx(t), id, "Acme", tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
				t.Fatalf("CreateTenant(%s): %v", id, err)
			}
			ctx := c.callerCtx(t, tk)

			quotas := transport.TenantQuotas{MaxKeys: new(int64(7)), Layers: limits}
			if _, err := c.tenants.UpdateTenantQuotas(ctx, &transport.UpdateTenantQuotasRequest{TenantID: id, Quotas: quotas}); err != nil {
				t.Fatalf("%s: UpdateTenantQuotas: %v", tk, err)
			}
			entitlements := transport.TenantEntitlements{AllowSQLiteVFS: true, Layers: grants}
			set, err := c.tenants.UpdateTenantEntitlements(ctx, &transport.UpdateTenantEntitlementsRequest{TenantID: id, Entitlements: entitlements})
			if err != nil {
				t.Fatalf("%s: UpdateTenantEntitlements: %v", tk, err)
			}
			unknown := []string{"pubsub.codecs", "pubsub.max_subscribers", "pubsub.max_topics"}
			wantLayers(t, "UpdateTenantEntitlements", set.Tenant, limits, grants, unknown)
			read, err := c.tenants.GetTenant(ctx, id)
			if err != nil {
				t.Fatalf("%s: GetTenant: %v", tk, err)
			}
			wantLayers(t, "GetTenant", read.Tenant, limits, grants, unknown)
			if q := read.Tenant.Quotas; q.MaxKeys == nil || *q.MaxKeys != 7 || !read.Tenant.Entitlements.AllowSQLiteVFS {
				t.Fatalf("%s: GetTenant returned %+v and %+v; want the database's own values beside the layers'", tk, q, read.Tenant.Entitlements)
			}

			// One layer changes its own number; the other's stay.
			changed, err := c.tenants.UpdateTenantQuotas(ctx, &transport.UpdateTenantQuotasRequest{
				TenantID: id, Quotas: transport.TenantQuotas{Layers: map[string]int64{"media.max_streams": 40}},
			})
			if err != nil {
				t.Fatalf("%s: second UpdateTenantQuotas: %v", tk, err)
			}
			want := maps.Clone(limits)
			want["media.max_streams"] = 40
			wantLayers(t, "second UpdateTenantQuotas", changed.Tenant, want, grants, unknown)
		})
	}
}

// TestTenantLayerLimits_AnEmbeddingNodeRefusesAnUnknownNameConformance: a node
// that runs inside a layer's process knows every dimension it enforces, so on
// every transport it refuses a limit under another name and keeps nothing.
func TestTenantLayerLimits_AnEmbeddingNodeRefusesAnUnknownNameConformance(t *testing.T) {
	const id = "acme"
	for _, tk := range userNotFoundTransports {
		t.Run(string(tk), func(t *testing.T) {
			c := bootCell(t, tk, layerLimitsPerms...)
			if _, err := c.node.Services().Tenant.CreateTenant(boundedCtx(t), id, "Acme", tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
				t.Fatalf("CreateTenant(%s): %v", id, err)
			}
			ctx := c.callerCtx(t, tk)
			if _, err := c.tenants.UpdateTenantQuotas(ctx, &transport.UpdateTenantQuotasRequest{
				TenantID: id, Quotas: transport.TenantQuotas{Layers: map[string]int64{"media.max_streams": 12}},
			}); err == nil {
				t.Fatalf("%s: UpdateTenantQuotas took a name the node does not know", tk)
			}
			read, err := c.tenants.GetTenant(ctx, id)
			if err != nil {
				t.Fatalf("%s: GetTenant: %v", tk, err)
			}
			if q := read.Tenant.Quotas; q != nil && len(q.Layers) != 0 {
				t.Fatalf("%s: the refused limit is on the record: %v", tk, q.Layers)
			}
		})
	}
}

// wireDimensions gives svc a registry that holds the dimensions of owner and
// keeps the names it does not know, as qrdbd's does.
func wireDimensions(t *testing.T, svc tenant.TenantServicer, owner string, dimensions ...quota.Dimension) {
	t.Helper()
	reg := quota.NewRegistry(true)
	if err := reg.Register(owner, dimensions...); err != nil {
		t.Fatalf("Register(%s): %v", owner, err)
	}
	if err := reg.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	w, ok := svc.(tenant.PlanRecordWiring)
	if !ok {
		t.Fatalf("%T takes no dimension registry", svc)
	}
	w.SetPlanRecord(reg, nil)
}

func wantLayers(t *testing.T, call string, got transport.TenantInfo, limits map[string]int64, grants map[string]transport.TenantEntitlementValue, unknown []string) {
	t.Helper()
	if got.Quotas == nil || !reflect.DeepEqual(got.Quotas.Layers, limits) {
		t.Fatalf("%s returned the quotas %+v; want the layers %v", call, got.Quotas, limits)
	}
	if got.Entitlements == nil || !reflect.DeepEqual(got.Entitlements.Layers, grants) {
		t.Fatalf("%s returned the entitlements %+v; want the layers %v", call, got.Entitlements, grants)
	}
	if !reflect.DeepEqual(got.NotEnforced, unknown) {
		t.Fatalf("%s lists %v as not enforced; want %v", call, got.NotEnforced, unknown)
	}
}
