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

package lifecycle_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// The tenant service a node serves refuses the node's own trust domain as a
// tenant ID, with the seal subsystem on and off.
func TestBuildServices_TenantCreateRefusesTheClusterTrustDomain(t *testing.T) {
	const trustDomain = "db.example.com"
	for _, sealed := range []bool{true, false} {
		name := "seal off"
		if sealed {
			name = "seal on"
		}
		t.Run(name, func(t *testing.T) {
			host := newLocalHost()
			t.Cleanup(func() { _ = host.Close() })
			hub := watch.NewHub()
			t.Cleanup(hub.Close)
			infra := lifecycle.Infra{
				Host:               host,
				WatchHub:           hub,
				DataDir:            t.TempDir(),
				ClusterTrustDomain: trustDomain,
			}
			if sealed {
				infra.SealEnabled = true
				infra.SealBarrier, infra.BarrierRegistry, infra.CredentialCoreSvc = newTestBarrier(t)
			}
			ctx := context.Background()
			node, err := lifecycle.BuildServices(ctx, infra)
			if err != nil {
				t.Fatalf("BuildServices: %v", err)
			}
			t.Cleanup(func() { _ = node.Stop(context.Background()) })

			_, err = node.Tenant.CreateTenant(ctx, trustDomain, "Cluster", tenant.IsolationPrefix, tenanttest.FirstAdmin())
			var tdErr *tenant.TenantTrustDomainError
			if !errors.As(err, &tdErr) || !errors.Is(err, tenant.ErrTenantIDIsClusterTrustDomain) {
				t.Fatalf("CreateTenant(%q) = %v, want *tenant.TenantTrustDomainError wrapping ErrTenantIDIsClusterTrustDomain", trustDomain, err)
			}
			if _, err := node.Tenant.GetTenant(ctx, trustDomain); !errors.Is(err, tenant.ErrTenantNotFound) {
				t.Fatalf("GetTenant after the refusal = %v, want ErrTenantNotFound", err)
			}
			if _, err := node.Tenant.CreateTenant(ctx, "acme", "Acme", tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
				t.Fatalf("CreateTenant(acme) = %v, want it created", err)
			}
		})
	}
}
