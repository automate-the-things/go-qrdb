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

var errStoreDown = errors.New("store down")

// unreadable is a resolver whose store fails every read.
type unreadable struct{}

func (unreadable) ResolveService(_ context.Context, _, name string) (abac.ServiceRecord, error) {
	if name == "" {
		return abac.ServiceRecord{}, nil
	}
	return abac.ServiceRecord{}, errStoreDown
}

// scopePrincipal is granted kv:get, kv:put and backup:verify, which only an
// identity of the system tenant may exercise, and users:create, which implies
// admin:capabilities.
const scopePrincipal = "abac-scope-test"

func init() {
	permission.RegisterRoleGrant(scopePrincipal,
		permission.KVGet, permission.KVPut, permission.BackupVerify, permission.UsersCreate)
}

// delegated is the answer to a caller that holds a delegation of acme with the
// one permission scope and asks for perm in target, whose only policy applies
// effect to selector for the permission in the rule. The identity carries its
// effective permissions as the auth middleware sets them.
func delegated(t *testing.T, inner auth.Authorizer, selector abac.SubjectSelector, effect abac.Effect, rule, scope, target string, perm permission.Permission) error {
	t.Helper()
	policy := &abac.Policy{
		APIVersion: "abac.quicbaas.io/v1",
		Kind:       "Policy",
		Metadata:   abac.PolicyMetadata{Name: "p", Tenant: target},
		Spec: abac.PolicySpec{
			Subjects: selector,
			Rules: []abac.Rule{{
				Name: "r", Effect: effect,
				Actions:   []string{permission.Action(permission.Permission(rule))},
				Resources: []string{permission.Resource(permission.Permission(rule))},
			}},
		},
	}
	authz, err := abac.Decorate(inner, abac.WithPolicies([]*abac.Policy{policy}), abac.WithServiceResolver(activeService{}))
	if err != nil {
		t.Fatal(err)
	}
	id := authtest.NewDelegation(t, delegation.Grant{Tenant: "acme", Principal: scopePrincipal, Scope: []string{scope}}).Identity(t)
	if permission.HasRoleGrant(scopePrincipal, permission.Permission(scope)) {
		id.ScopePermissions = []string{scope}
	}
	return authz.Authorize(tenant.WithTenantID(context.Background(), target), id, permission.Resource(perm), permission.Action(perm))
}

// selectors are the ways a policy selects the delegated caller.
var selectors = map[string]abac.SubjectSelector{
	"by service":        {Services: []string{scopePrincipal}},
	"any authenticated": {Authenticated: true},
}

// A policy's allow gives a delegated caller nothing: the inner authorizer
// answers, also for an operation the delegation names.
func TestDelegation_AllowDoesNotAnswer(t *testing.T) {
	for name, selector := range selectors {
		for _, scope := range []string{"kv:get", "kv:put", "kv:delete", "kv:*"} {
			t.Run(name+" scope "+scope, func(t *testing.T) {
				err := delegated(t, refusing{}, selector, abac.EffectAllow, "kv:get", scope, "acme", permission.KVGet)
				if !errors.Is(err, errInnerRefused) {
					t.Fatalf("Authorize = %v, want the inner authorizer's %v", err, errInnerRefused)
				}
			})
		}
	}
}

// Over the node's RBAC authorizer, a delegated caller is allowed the permission
// its delegation gives it, and refused one that only the system tenant may
// exercise, although the scope and the principal's grants both hold it and a
// policy allows it.
func TestDelegation_RBACDecidesUnderAnAllow(t *testing.T) {
	inner := rbac.New(authtest.BuiltInRoles(t, "acme", "globex"))
	for name, selector := range selectors {
		t.Run(name, func(t *testing.T) {
			if err := delegated(t, inner, selector, abac.EffectAllow, "kv:get", "kv:get", "acme", permission.KVGet); err != nil {
				t.Errorf("kv:get in the delegating tenant = %v, want it allowed", err)
			}
			var denied *rbac.PermissionDeniedError
			if err := delegated(t, inner, selector, abac.EffectAllow, "backup:verify", "backup:verify", "acme", permission.BackupVerify); !errors.As(err, &denied) {
				t.Errorf("backup:verify = %v, want *rbac.PermissionDeniedError", err)
			}
			for _, target := range []string{"globex", tenantid.System} {
				denied = nil
				if err := delegated(t, inner, selector, abac.EffectAllow, "kv:get", "kv:get", target, permission.KVGet); !errors.As(err, &denied) {
					t.Errorf("kv:get in %s = %v, want *rbac.PermissionDeniedError", target, err)
				}
			}
		})
	}
}

// An allow of a permission that implies the requested one gives a delegated
// caller nothing either.
func TestDelegation_ImplyingAllowDoesNotAnswer(t *testing.T) {
	for name, selector := range selectors {
		for _, scope := range []string{"users:create", "kv:delete"} {
			t.Run(name+" scope "+scope, func(t *testing.T) {
				err := delegated(t, refusing{}, selector, abac.EffectAllow, "users:create", scope, "acme", permission.AdminCapabilities)
				if !errors.Is(err, errInnerRefused) {
					t.Fatalf("Authorize = %v, want the inner authorizer's %v", err, errInnerRefused)
				}
			})
		}
	}
}

// A deny refuses a delegated caller what RBAC grants it.
func TestDelegation_DenyWins(t *testing.T) {
	inner := rbac.New(authtest.BuiltInRoles(t, "acme"))
	for name, selector := range selectors {
		t.Run(name, func(t *testing.T) {
			var denied *abac.PolicyDeniedError
			if err := delegated(t, inner, selector, abac.EffectDeny, "kv:get", "kv:get", "acme", permission.KVGet); !errors.As(err, &denied) {
				t.Fatalf("Authorize = %v, want *abac.PolicyDeniedError", err)
			}
		})
	}
}

// No allow counts for a delegated caller, so no record is read for one: with
// the store down it is answered as without the policy.
func TestDelegation_ReadsNoRecord(t *testing.T) {
	policy := &abac.Policy{
		APIVersion: "abac.quicbaas.io/v1",
		Kind:       "Policy",
		Metadata:   abac.PolicyMetadata{Name: "p", Tenant: "acme"},
		Spec: abac.PolicySpec{
			Subjects: abac.SubjectSelector{Services: []string{scopePrincipal}},
			Rules:    []abac.Rule{{Name: "r", Effect: abac.EffectAllow, Actions: []string{"get"}, Resources: []string{"kv"}}},
		},
	}
	authz, err := abac.Decorate(refusing{}, abac.WithPolicies([]*abac.Policy{policy}), abac.WithServiceResolver(unreadable{}))
	if err != nil {
		t.Fatal(err)
	}
	ctx := tenant.WithTenantID(context.Background(), "acme")
	id := authtest.NewDelegation(t, delegation.Grant{Tenant: "acme", Principal: scopePrincipal, Scope: []string{"kv:get"}}).Identity(t)
	if err := authz.Authorize(ctx, id, "kv", "get"); !errors.Is(err, errInnerRefused) {
		t.Fatalf("a delegated call = %v, want the inner authorizer's %v", err, errInnerRefused)
	}
	if err := authz.Authorize(ctx, auth.NewServicePrincipal(scopePrincipal, "acme", nil), "kv", "get"); !errors.Is(err, errStoreDown) {
		t.Fatalf("the service's own call = %v, want the store's %v", err, errStoreDown)
	}
}
