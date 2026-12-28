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

package abac_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/abac"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/delegation"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

var errInnerRefused = errors.New("inner refused")

type refusing struct{}

func (refusing) Authorize(context.Context, *auth.Identity, string, string) error {
	return errInnerRefused
}

type activeService struct{}

func (activeService) ResolveService(context.Context, string, string) (abac.ServiceRecord, error) {
	return abac.ServiceRecord{ID: "id-billing", Active: true}, nil
}

// delegated is what a policy's allow gives a caller that holds a delegation of
// acme with the given scope and asks for kv action in target. inner answers what
// no policy may.
func delegated(t *testing.T, inner auth.Authorizer, selector abac.SubjectSelector, scope, target, action string) error {
	t.Helper()
	policy := &abac.Policy{
		APIVersion: "abac.quicbaas.io/v1",
		Kind:       "Policy",
		Metadata:   abac.PolicyMetadata{Name: "p", Tenant: target},
		Spec: abac.PolicySpec{
			Subjects: selector,
			Rules:    []abac.Rule{{Name: "r", Effect: abac.EffectAllow, Actions: []string{"get", "delete"}, Resources: []string{"kv"}}},
		},
	}
	authz, err := abac.Decorate(inner, abac.WithPolicies([]*abac.Policy{policy}), abac.WithServiceResolver(activeService{}))
	if err != nil {
		t.Fatal(err)
	}
	id := authtest.NewDelegation(t, delegation.Grant{Tenant: "acme", Principal: scopePrincipal, Scope: []string{scope}}).Identity(t)
	return authz.Authorize(tenant.WithTenantID(context.Background(), target), id, "kv", action)
}

// scopePrincipal is granted kv:get and kv:put.
const scopePrincipal = "abac-scope-test"

func init() {
	permission.RegisterRoleGrant(scopePrincipal, permission.KVGet, permission.KVPut)
}

// A policy's allow does not reach beyond the scope of a delegation.
func TestAllowStaysInsideTheDelegationScope(t *testing.T) {
	for name, selector := range map[string]abac.SubjectSelector{
		"by service":        {Services: []string{scopePrincipal}},
		"any authenticated": {Authenticated: true},
	} {
		for scope, want := range map[string]error{"kv:get": nil, "kv:put": errInnerRefused} {
			t.Run(name+" scope "+scope, func(t *testing.T) {
				if got := delegated(t, refusing{}, selector, scope, "acme", "get"); !errors.Is(got, want) {
					t.Fatalf("Authorize = %v, want %v", got, want)
				}
			})
		}
	}
}

// A scope confers only what the principal itself is granted: an allow of an
// operation the scope names and the principal does not hold answers nothing.
func TestAllowStaysInsideThePrincipalsGrants(t *testing.T) {
	for scope, action := range map[string]string{"kv:delete": "delete", "kv:*": "get"} {
		if err := delegated(t, refusing{}, abac.SubjectSelector{Authenticated: true}, scope, "acme", action); !errors.Is(err, errInnerRefused) {
			t.Errorf("scope %s, operation %s = %v, want %v", scope, action, err, errInnerRefused)
		}
	}
}

// No policy admits a delegated caller to another tenant than the one that
// issued the delegation: the node's RBAC authorizer refuses it there.
func TestAllowStaysInTheDelegatingTenant(t *testing.T) {
	selector := abac.SubjectSelector{Authenticated: true}
	inner := rbac.New(authtest.BuiltInRoles(t, "acme", "globex"))
	if err := delegated(t, inner, selector, "kv:get", "acme", "get"); err != nil {
		t.Fatalf("in the delegating tenant = %v, want it allowed", err)
	}
	for _, target := range []string{"globex", tenantid.System} {
		var denied *rbac.PermissionDeniedError
		if err := delegated(t, inner, selector, "kv:get", target, "get"); !errors.As(err, &denied) {
			t.Errorf("in %s = %v, want *rbac.PermissionDeniedError", target, err)
		}
	}
}
