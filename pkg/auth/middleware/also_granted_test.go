// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package middleware

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/abac"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// A holder of users:create reads the capability report without
// admin:capabilities (pkg/internal/impliedgrant): the Go SDK reads it to confirm
// pending-user-ttl before it sends a TTL (clause (5), review finding #2465).
// These tests drive the real RBAC authorizer and role store, so enforcement
// (AuthorizeTenant) and the Authorize endpoint's answer
// (EvaluateAuthorization) are checked to agree.

// impliedFixture returns a middleware over authz and the role store behind
// it, with built-in roles seeded in acme.
func impliedFixture(t *testing.T, wrap func(auth.Authorizer) auth.Authorizer) (*AuthMiddleware, role.RoleServicer) {
	t.Helper()
	roles := authtest.BuiltInRoles(t, tenantid.System, "acme")
	var authz auth.Authorizer = rbac.New(roles)
	if wrap != nil {
		authz = wrap(authz)
	}
	return New(authz), roles
}

// enforcedAndAnswered returns what enforcement and the Authorize endpoint
// say about caller holding perm in acme, failing the test when they differ.
func enforcedAndAnswered(t *testing.T, m *AuthMiddleware, caller *auth.Identity, perm permission.Permission) error {
	t.Helper()
	ctx := callerCtx(caller)
	enforced := m.AuthorizeTenant(ctx, "acme", perm)
	decision, err := m.EvaluateAuthorization(ctx, nil, permission.Resource(perm), permission.Action(perm))
	if err != nil {
		t.Fatalf("%s: EvaluateAuthorization(%s) failed: %v", caller.Subject, perm, err)
	}
	if (enforced == nil) != (decision == nil) {
		t.Fatalf("%s, %s: enforcement says %v, the Authorize endpoint says %v", caller.Subject, perm, enforced, decision)
	}
	return enforced
}

func TestImpliedGrant_UsersCreateReadsCapabilities(t *testing.T) {
	m, roles := impliedFixture(t, nil)
	prov := authtest.Grant(t, roles, &auth.Identity{Subject: "prov", TenantID: "acme"}, permission.UsersCreate)
	admin := authtest.Grant(t, roles, &auth.Identity{Subject: "admin", TenantID: "acme"}, permission.AdminCapabilities)
	reader := authtest.Grant(t, roles, &auth.Identity{Subject: "reader", TenantID: "acme"}, permission.UsersRead)

	for _, caller := range []*auth.Identity{prov, admin} {
		if err := enforcedAndAnswered(t, m, caller, permission.AdminCapabilities); err != nil {
			t.Fatalf("%s: admin:capabilities refused: %v", caller.Subject, err)
		}
	}
	if err := enforcedAndAnswered(t, m, reader, permission.AdminCapabilities); !errors.Is(err, auth.ErrUnauthorized) {
		t.Fatalf("users:read holder, admin:capabilities = %v; want ErrUnauthorized", err)
	}
	// One-way, and confined to admin:capabilities.
	for _, perm := range []permission.Permission{permission.AdminStatus, permission.AdminDrain, permission.UsersDelete} {
		if err := enforcedAndAnswered(t, m, prov, perm); !errors.Is(err, auth.ErrUnauthorized) {
			t.Fatalf("users:create holder, %s = %v; want ErrUnauthorized", perm, err)
		}
	}
	if err := enforcedAndAnswered(t, m, admin, permission.UsersCreate); !errors.Is(err, auth.ErrUnauthorized) {
		t.Fatalf("admin:capabilities holder, users:create = %v; want ErrUnauthorized", err)
	}
}

// An explicit ABAC denial of admin:capabilities stays final for a
// users:create holder: the implied grant is an RBAC grant, and the policy
// layer in front of RBAC evaluates the requested operation itself.
func TestImpliedGrant_ExplicitPolicyDenialIsFinal(t *testing.T) {
	deny := &abac.Policy{
		APIVersion: "abac.qrdb.io/v1",
		Kind:       abac.PolicyKind,
		Metadata:   abac.PolicyMetadata{Name: "no-capabilities", Tenant: "acme"},
		Spec: abac.PolicySpec{
			Subjects: abac.SubjectSelector{Any: true},
			Rules: []abac.Rule{{
				Name: "deny-capabilities", Effect: abac.EffectDeny,
				Resources: []string{"admin"}, Actions: []string{"capabilities"},
			}},
		},
	}
	m, roles := impliedFixture(t, func(inner auth.Authorizer) auth.Authorizer {
		authz, err := abac.Decorate(inner, abac.WithPolicies([]*abac.Policy{deny}))
		if err != nil {
			t.Fatalf("abac.Decorate: %v", err)
		}
		return authz
	})
	prov := authtest.Grant(t, roles, &auth.Identity{Subject: "prov", TenantID: "acme"}, permission.UsersCreate)
	var denied *abac.PolicyDeniedError
	if err := enforcedAndAnswered(t, m, prov, permission.AdminCapabilities); !errors.As(err, &denied) {
		t.Fatalf("users:create holder under a policy denying admin:capabilities = %v; want *abac.PolicyDeniedError", err)
	}
	// The policy denies only the report: the holder still creates users.
	if err := enforcedAndAnswered(t, m, prov, permission.UsersCreate); err != nil {
		t.Fatalf("users:create refused: %v", err)
	}
}

// A delegated or token identity carries scope permissions and no roles: a
// scope of users:create admits users:create and nothing it does not name, so
// a delegation is never widened to admin:capabilities (docs/SPEC.md,
// delegation out-of-scope refusal).
func TestImpliedGrant_ScopePermissionsAreNotWidened(t *testing.T) {
	m, _ := impliedFixture(t, nil)
	delegated := &auth.Identity{Subject: "svc", TenantID: "acme", ScopePermissions: []string{string(permission.UsersCreate)}}
	if err := enforcedAndAnswered(t, m, delegated, permission.UsersCreate); err != nil {
		t.Fatalf("scope users:create refused users:create: %v", err)
	}
	if err := enforcedAndAnswered(t, m, delegated, permission.AdminCapabilities); !errors.Is(err, auth.ErrUnauthorized) {
		t.Fatalf("scope users:create, admin:capabilities = %v; want ErrUnauthorized", err)
	}
}

// policyDecorated returns a wrap for impliedFixture that puts policies in
// front of the RBAC authorizer.
func policyDecorated(t *testing.T, policies ...*abac.Policy) func(auth.Authorizer) auth.Authorizer {
	return func(inner auth.Authorizer) auth.Authorizer {
		authz, err := abac.Decorate(inner, abac.WithPolicies(policies))
		if err != nil {
			t.Fatalf("abac.Decorate: %v", err)
		}
		return authz
	}
}

// acmePolicy returns an acme policy, for any subject, with one rule of
// effect over resource:action.
func acmePolicy(name string, effect abac.Effect, perm permission.Permission) *abac.Policy {
	return &abac.Policy{
		APIVersion: "abac.qrdb.io/v1",
		Kind:       abac.PolicyKind,
		Metadata:   abac.PolicyMetadata{Name: name, Tenant: "acme"},
		Spec: abac.PolicySpec{
			Subjects: abac.SubjectSelector{Any: true},
			Rules: []abac.Rule{{
				Name: name, Effect: effect,
				Resources: []string{permission.Resource(perm)}, Actions: []string{permission.Action(perm)},
			}},
		},
	}
}

// A provisioner whose users:create only an ABAC allow admits, with no role
// granting it and no policy on admin:capabilities, reads the capability
// report as a role holder does, so the Go SDK still sends its pending-user
// TTL (review finding #2529). An explicit denial of the report stays final,
// and a delegated or token identity is not widened by the policy.
func TestImpliedGrant_ABACOnlyProvisionerReadsCapabilities(t *testing.T) {
	m, _ := impliedFixture(t, policyDecorated(t, acmePolicy("abac-provisioner", abac.EffectAllow, permission.UsersCreate)))
	prov := &auth.Identity{Subject: "prov", TenantID: "acme"}
	if err := enforcedAndAnswered(t, m, prov, permission.UsersCreate); err != nil {
		t.Fatalf("ABAC-allowed users:create refused: %v", err)
	}
	if err := enforcedAndAnswered(t, m, prov, permission.AdminCapabilities); err != nil {
		t.Fatalf("ABAC-only provisioner, admin:capabilities refused: %v", err)
	}
	// One-way, and confined to admin:capabilities.
	if err := enforcedAndAnswered(t, m, prov, permission.AdminStatus); !errors.Is(err, auth.ErrUnauthorized) {
		t.Fatalf("ABAC-only provisioner, admin:status = %v; want ErrUnauthorized", err)
	}
	scoped := &auth.Identity{Subject: "svc", TenantID: "acme", ScopePermissions: []string{string(permission.UsersCreate)}}
	if err := enforcedAndAnswered(t, m, scoped, permission.AdminCapabilities); !errors.Is(err, auth.ErrUnauthorized) {
		t.Fatalf("scoped identity under an ABAC users:create allow, admin:capabilities = %v; want ErrUnauthorized", err)
	}

	denied, _ := impliedFixture(t, policyDecorated(t,
		acmePolicy("abac-provisioner", abac.EffectAllow, permission.UsersCreate),
		acmePolicy("no-capabilities", abac.EffectDeny, permission.AdminCapabilities)))
	var policyDenied *abac.PolicyDeniedError
	if err := enforcedAndAnswered(t, denied, prov, permission.AdminCapabilities); !errors.As(err, &policyDenied) {
		t.Fatalf("ABAC-only provisioner under a report denial = %v; want *abac.PolicyDeniedError", err)
	}
}

// failingResolve is a role store whose permission resolution fails.
type failingResolve struct {
	role.RoleServicer
	err error
}

func (f *failingResolve) ResolvePermissions(context.Context, []string) ([]permission.Permission, error) {
	return nil, f.err
}

// A role store failure while a users:create holder reads the report is an
// operational error, never a permission denial: the SDK must not take it
// for a server that predates the grant.
func TestImpliedGrant_ResolveFailureIsNotADenial(t *testing.T) {
	_, roles := impliedFixture(t, nil)
	prov := authtest.Grant(t, roles, &auth.Identity{Subject: "prov", TenantID: "acme"}, permission.UsersCreate)
	cause := errors.New("role store unavailable")
	m := New(rbac.New(&failingResolve{RoleServicer: roles, err: cause}))
	err := m.AuthorizeTenant(callerCtx(prov), "acme", permission.AdminCapabilities)
	if err == nil || errors.Is(err, auth.ErrUnauthorized) || !errors.Is(err, cause) {
		t.Fatalf("admin:capabilities with the role store down = %v; want the store failure, not a denial", err)
	}
}
