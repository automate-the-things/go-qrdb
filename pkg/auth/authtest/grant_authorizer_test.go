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

package authtest

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// inTenant is a context targeting tenantID.
func inTenant(tenantID string) context.Context {
	return tenant.WithTenantID(context.Background(), tenantID)
}

func TestGrantAuthorizer_AllowsOnlyWhatIsGranted(t *testing.T) {
	g := NewGrantAuthorizer(map[string][]string{"alice": {"kv:get"}})
	alice := &auth.Identity{Subject: "alice", TenantID: "t1"}
	if err := g.Authorize(inTenant("t1"), alice, "kv", "get"); err != nil {
		t.Fatalf("granted kv:get = %v, want nil", err)
	}
	if err := g.Authorize(inTenant("t1"), alice, "kv", "put"); !errors.Is(err, auth.ErrUnauthorized) {
		t.Fatalf("ungranted kv:put = %v, want ErrUnauthorized", err)
	}
	bob := &auth.Identity{Subject: "bob", TenantID: "t1"}
	if err := g.Authorize(inTenant("t1"), bob, "kv", "get"); !errors.Is(err, auth.ErrUnauthorized) {
		t.Fatalf("subject with no grants = %v, want ErrUnauthorized", err)
	}
}

func TestGrantAuthorizer_DeniesAnIdentityOutsideTheTargetedTenant(t *testing.T) {
	g := NewGrantAuthorizer(map[string][]string{"alice": {"kv:get"}})
	alice := &auth.Identity{Subject: "alice", TenantID: "t1"}
	if err := g.Authorize(inTenant("t2"), alice, "kv", "get"); !errors.Is(err, auth.ErrUnauthorized) {
		t.Fatalf("t1 identity in a t2 request = %v, want ErrUnauthorized", err)
	}
	if err := g.Authorize(context.Background(), alice, "kv", "get"); !errors.Is(err, auth.ErrUnauthorized) {
		t.Fatalf("no targeted tenant = %v, want ErrUnauthorized", err)
	}
}

func TestGrantAuthorizer_RecordsEveryEvaluatedSubject(t *testing.T) {
	g := NewGrantAuthorizer(nil)
	if g.Evaluated("alice") {
		t.Fatal("alice reported evaluated before any call")
	}
	_ = g.Authorize(inTenant("t1"), &auth.Identity{Subject: "alice", TenantID: "t1"}, "kv", "get")
	_ = g.Authorize(inTenant("t2"), &auth.Identity{Subject: "bob", TenantID: "t1"}, "kv", "get")
	if !g.Evaluated("alice") || !g.Evaluated("bob") {
		t.Fatal("an evaluated subject was not recorded, allowed or denied")
	}
	if g.Evaluated("carol") {
		t.Fatal("carol reported evaluated without a call")
	}
}
