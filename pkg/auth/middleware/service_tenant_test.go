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

package middleware

import (
	"context"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/abac"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// servicePolicy allows every service of services every action in tenantID.
func servicePolicy(tenantID string, services ...string) *abac.Policy {
	return &abac.Policy{
		APIVersion: "abac.qrdb.io/v1",
		Kind:       abac.PolicyKind,
		Metadata:   abac.PolicyMetadata{Name: "services", Tenant: tenantID},
		Spec: abac.PolicySpec{
			Subjects: abac.SubjectSelector{Services: services},
			Rules:    []abac.Rule{{Name: "all", Effect: abac.EffectAllow, Resources: []string{"*"}, Actions: []string{"*"}}},
		},
	}
}

type oneService struct{ tenantID, name, id string }

func (o oneService) ResolveService(_ context.Context, tenantID, name string) (abac.ServiceRecord, error) {
	if tenantID != o.tenantID || name != o.name {
		return abac.ServiceRecord{}, nil
	}
	return abac.ServiceRecord{ID: o.id, Active: true}, nil
}

// TestServiceReachesAnotherTenantByItsPolicyAlone: a policy of the system
// tenant opens no other tenant to a system service, on any of the paths that
// decide about a tenant a request names. The target's own policy does.
func TestServiceReachesAnotherTenantByItsPolicyAlone(t *testing.T) {
	const id = "5b0f6f5e-3c0e-4d0c-8a53-2f8f6f1f0a11"
	login := auth.ServiceLogin{TenantID: tenantid.System, PrincipalID: id, CredentialID: "c-1", Name: "billing"}
	for name, tc := range map[string]struct {
		target []*abac.Policy
		admits bool
	}{
		"a target without a policy":              {},
		"a target whose policy names another":    {target: []*abac.Policy{servicePolicy("acme", "0e5f3c1a-7f63-4a53-9be1-0f1f6c0d2b22")}},
		"a target whose policy names it by name": {target: []*abac.Policy{servicePolicy("acme", "billing")}},
		"a target whose policy names it":         {target: []*abac.Policy{servicePolicy("acme", id)}, admits: true},
	} {
		t.Run(name, func(t *testing.T) {
			authz, err := abac.Decorate(rbac.New(authtest.BuiltInRoles(t, tenantid.System, "acme", "globex")),
				abac.WithPolicies(append([]*abac.Policy{servicePolicy(tenantid.System, "billing", id)}, tc.target...)),
				abac.WithServiceResolver(oneService{tenantid.System, "billing", id}))
			if err != nil {
				t.Fatal(err)
			}
			m := New(authz, WithIsolationPolicyReader(operatorAccess()))
			ctx := as(authtest.ServiceIdentity(t, login))
			if err := m.AuthorizeTenantTarget(ctx, tenantid.System, permission.TenantsRead); err != nil {
				t.Fatalf("in its own tenant = %v", err)
			}
			if err := m.AuthorizeTenantTarget(ctx, "acme", permission.TenantsRead); (err == nil) != tc.admits {
				t.Errorf("AuthorizeTenantTarget(acme) = %v, admitted must be %v", err, tc.admits)
			}
			if err := m.AuthorizeTenant(ctx, "acme", permission.KVGet); (err == nil) != tc.admits {
				t.Errorf("AuthorizeTenant(acme) = %v, admitted must be %v", err, tc.admits)
			}
			if _, err := m.AuthorizeCrossTenantRead(ctx, "acme", permission.UsersRead); (err == nil) != tc.admits {
				t.Errorf("AuthorizeCrossTenantRead(acme) = %v, admitted must be %v", err, tc.admits)
			}
			if err := m.AuthorizeTenantTarget(ctx, "globex", permission.TenantsRead); err == nil {
				t.Error("a tenant without a policy was opened")
			}
			own, err := m.FilterTenantList(ctx, allTenants())
			if err != nil || !slices.Equal(tenantIDs(own), []string{tenantid.System}) {
				t.Errorf("FilterTenantList = %v, %v, want its own tenant alone", tenantIDs(own), err)
			}
		})
	}
}
