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

//go:build !integration

package node

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/delegation"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

func TestParseServicePrincipal_AcceptsValidNames(t *testing.T) {
	if got, err := parseServicePrincipal(nil); got != "" || err != nil {
		t.Fatalf("unconfigured = (%q, %v), want (\"\", nil)", got, err)
	}
	for _, name := range []string{"xkms", "quicbaas", "trusted-platform", "a", "0x.svc_1", strings.Repeat("a", delegation.MaxPrincipalLen)} {
		if got, err := parseServicePrincipal(&name); got != name || err != nil {
			t.Errorf("%q = (%q, %v), want accepted", name, got, err)
		}
	}
}

func TestParseServicePrincipal_RefusesInvalidNames(t *testing.T) {
	for _, name := range []string{
		"", strings.Repeat("a", delegation.MaxPrincipalLen+1),
		"so", "admin", "operator", "user", "auditor",
		"XKMS", "-xkms", ".xkms", "_xkms", "xk ms", "xkms:", "qrdb-service:xkms", "xkms/ca", "xkmś",
	} {
		_, err := parseServicePrincipal(&name)
		var cfgErr *ConfigError
		if !errors.As(err, &cfgErr) || cfgErr.Field != servicePrincipalField {
			t.Errorf("%q: err = %v, want *ConfigError on %s", name, err, servicePrincipalField)
		}
	}
}

func TestNewStandaloneNode_RefusesInvalidServicePrincipal(t *testing.T) {
	_, err := NewStandaloneNode(context.Background(), newMemoryNodeConfig(t), nil, WithServicePrincipal("admin"))
	var cfgErr *ConfigError
	if !errors.As(err, &cfgErr) || cfgErr.Field != servicePrincipalField {
		t.Fatalf("err = %v, want *ConfigError on %s", err, servicePrincipalField)
	}
}

func TestServiceContext_BindsTheGrantedPrincipal(t *testing.T) {
	const name = "svc-context-shape-test"
	permission.RegisterRoleGrant(name, permission.AdminStatus, permission.AdminPeers)
	n := &Node{servicePrincipal: name}

	ctx, err := n.ServiceContext(context.Background())
	if err != nil {
		t.Fatalf("ServiceContext: %v", err)
	}
	id := auth.IdentityFromContext(ctx)
	if !auth.IsServicePrincipal(id) || id.Subject != auth.ServicePrincipalSubjectPrefix+name || id.TenantID != tenantid.System {
		t.Fatalf("identity = %+v, want service principal %q in the system tenant", id, name)
	}
	want := []string{string(permission.AdminPeers), string(permission.AdminStatus)}
	if !slices.Equal(id.ScopePermissions, want) || len(id.Roles) != 0 {
		t.Fatalf("ScopePermissions = %v, Roles = %v; want exactly %v and no roles", id.ScopePermissions, id.Roles, want)
	}
}

// A node that holds a service principal but has no server -- it is
// recycling its data plane -- refuses a delegation with the retryable
// recycling error rather than presenting it.
func TestMintDelegation_RefusedWhileRecycling(t *testing.T) {
	n := &Node{servicePrincipal: "billing"}
	got, err := n.MintDelegation(context.Background(), &service.MintDelegationRequest{TenantID: "acme"})
	var recycling *service.DataPlaneRecyclingError
	if got != nil || !errors.As(err, &recycling) || recycling.Service != "delegation mint" {
		t.Fatalf("MintDelegation = %+v, %v; want *service.DataPlaneRecyclingError for the delegation mint", got, err)
	}
}

func TestDelegatedContext_RefusedWhileRecycling(t *testing.T) {
	n := &Node{servicePrincipal: "billing"}
	ctx, err := n.DelegatedContext(context.Background(), nil)
	var recycling *service.DataPlaneRecyclingError
	if ctx != nil || !errors.As(err, &recycling) || recycling.Service != "delegated context" {
		t.Fatalf("DelegatedContext = %v, %v; want *service.DataPlaneRecyclingError for the delegated context", ctx, err)
	}
	if errors.Is(err, ErrNoServicePrincipal) {
		t.Fatal("a recycling refusal must not read as a missing service principal")
	}
}
