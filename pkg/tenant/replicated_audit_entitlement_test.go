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

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// TestReplicatedAuditEnabled_DefaultIsFalse asserts the secure default: a
// freshly created tenant with no explicit entitlement grant is NOT entitled
// to the replicated audit chain.
func TestReplicatedAuditEnabled_DefaultIsFalse(t *testing.T) {
	svc, _ := newTestService(t)
	ctx := context.Background()

	if _, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}

	on, err := svc.ReplicatedAuditEnabled(ctx, "acme")
	if err != nil {
		t.Fatalf("ReplicatedAuditEnabled: %v", err)
	}
	if on {
		t.Fatal("want false by default")
	}
}

// TestReplicatedAuditEnabled_ExplicitGrant asserts a tenant whose
// entitlements explicitly set AllowReplicatedAudit is reported entitled.
func TestReplicatedAuditEnabled_ExplicitGrant(t *testing.T) {
	svc, _ := newTestService(t)
	ctx := context.Background()

	if _, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if _, err := svc.UpdateEntitlements(ctx, "acme", &quota.Entitlements{AllowReplicatedAudit: true}); err != nil {
		t.Fatalf("UpdateEntitlements: %v", err)
	}

	on, err := svc.ReplicatedAuditEnabled(ctx, "acme")
	if err != nil {
		t.Fatalf("ReplicatedAuditEnabled: %v", err)
	}
	if !on {
		t.Fatal("want true after explicit grant")
	}
}

// TestReplicatedAuditEnabled_SystemTenantNotImplicitlyEntitled asserts the
// system tenant is NOT implicitly entitled here, unlike CheckIsolation and
// CheckBarrierMode: the platform-event trail is governed by a separate
// setting this method does not read.
func TestReplicatedAuditEnabled_SystemTenantNotImplicitlyEntitled(t *testing.T) {
	svc, _ := newTestService(t)
	ctx := context.Background()

	on, err := svc.ReplicatedAuditEnabled(ctx, tenantid.System)
	if err != nil {
		t.Fatalf("ReplicatedAuditEnabled: %v", err)
	}
	if on {
		t.Fatal("system tenant must not be implicitly entitled")
	}
}

// TestReplicatedAuditEnabled_UnknownTenantDefaults asserts a tenant with no
// metadata record at all (never created) resolves through the same
// configured-default path as effectiveEntitlements, rather than erroring.
func TestReplicatedAuditEnabled_UnknownTenantDefaults(t *testing.T) {
	svc, _ := newTestService(t)
	ctx := context.Background()

	on, err := svc.ReplicatedAuditEnabled(ctx, "never-created")
	if err != nil {
		t.Fatalf("ReplicatedAuditEnabled: %v", err)
	}
	if on {
		t.Fatal("want false for an unregistered tenant under the built-in defaults")
	}
}
