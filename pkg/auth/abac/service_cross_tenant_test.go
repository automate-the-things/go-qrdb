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

package abac

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// homeBilling names the principal billing of tenant home, from any tenant.
const homeBilling = "spiffe://home/svc/billing"

func crossTenantRecords() map[string]ServiceRecord {
	return map[string]ServiceRecord{
		"home/billing":   {ID: "id-billing", Active: true},
		"home/retired":   {ID: "id-retired"},
		"third/billing":  {ID: "id-third", Active: true},
		"acme/billing":   {ID: "id-acme", Active: true},
		"system/billing": {ID: "id-system", Active: true},
		"Bad_Td/billing": {ID: "id-bad", Active: true},
	}
}

func selecting(tenantID string, selector SubjectSelector) *Policy {
	p := servicePolicy(tenantID, EffectAllow)
	p.Spec.Subjects = selector
	return p
}

// TestCrossTenantService_Allow asks for kv:read in tenant acme, which only a
// policy can allow: the inner authorizer refuses.
func TestCrossTenantService_Allow(t *testing.T) {
	service := func(name, tenantID string) *auth.Identity {
		id := auth.NewServicePrincipal(name, tenantID, []string{"kv:read"})
		id.Roles, id.Groups = []string{"Admin"}, []string{"ops"}
		return id
	}
	home := service("billing", "home")
	allow := func(tenantID string, entries ...string) *Policy {
		return servicePolicy(tenantID, EffectAllow, entries...)
	}
	marked := service("billing", "home")
	marked.Subject = "billing"
	tests := []struct {
		name     string
		policy   *Policy
		subject  *auth.Identity
		admitted bool
	}{
		{"named with its tenant by the target", allow("acme", homeBilling), home, true},
		{"its own tenant's principal named with its tenant", allow("acme", "spiffe://acme/svc/billing"), service("billing", "acme"), true},

		{"a system principal named with its tenant", allow("acme", "spiffe://system/svc/billing"), service("billing", tenantid.System), false},
		{"a principal of no tenant named as the system's", allow("acme", "spiffe://system/svc/billing"), service("billing", ""), false},
		{"named by its own tenant", allow("home", homeBilling), home, false},
		{"named by the system tenant", allow(tenantid.System, homeBilling), home, false},
		{"a system principal named by the system tenant", allow(tenantid.System, "billing", "spiffe://system/svc/billing"), service("billing", tenantid.System), false},
		{"named by another tenant", allow("third", homeBilling), home, false},

		{"the same name in a third tenant", allow("acme", homeBilling), service("billing", "third"), false},
		{"the same name in the target", allow("acme", homeBilling), service("billing", "acme"), false},
		{"another name in its tenant", allow("acme", homeBilling), service("retired", "home"), false},
		{"a user of that name", allow("acme", homeBilling), &auth.Identity{Subject: "billing", TenantID: "home"}, false},
		{"a user whose subject is the entry", allow("acme", homeBilling), &auth.Identity{Subject: homeBilling, TenantID: "home"}, false},
		{"marked a service without its subject", allow("acme", homeBilling, "billing"), marked, false},

		{"disabled", allow("acme", "spiffe://home/svc/retired"), service("retired", "home"), false},
		{"without a record", allow("acme", "spiffe://home/svc/ghost"), service("ghost", "home"), false},
		{"of a tenant no SPIFFE ID can name", allow("acme", "", "spiffe://Bad_Td/svc/billing"), service("billing", "Bad_Td"), false},

		{"by its bare name", allow("acme", "billing"), home, false},
		{"by its record id", allow("acme", "id-billing"), home, false},
		{"by its subject", allow("acme", "qrdb-service:billing"), home, false},
		{"by a user entry", selecting("acme", SubjectSelector{Users: []string{home.Subject}}), home, false},
		{"by its role at home", selecting("acme", SubjectSelector{Roles: []string{"Admin"}}), home, false},
		{"by its group at home", selecting("acme", SubjectSelector{Groups: []string{"ops"}}), home, false},
		{"by an attribute", selecting("acme", SubjectSelector{Match: map[string]interface{}{auth.ServicePrincipalMetadataKey: "billing"}}), home, false},
		{"by any", selecting("acme", SubjectSelector{Any: true}), home, false},
		{"by authenticated", selecting("acme", SubjectSelector{Authenticated: true}), home, false},
		{"by no selector", selecting("acme", SubjectSelector{}), home, false},
		{"by the system tenant's any", selecting(tenantid.System, SubjectSelector{Any: true}), home, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			authz, err := Decorate(answering{err: errInner}, WithPolicies([]*Policy{tt.policy}),
				WithServiceResolver(stubServices{records: crossTenantRecords()}))
			if err != nil {
				t.Fatal(err)
			}
			ctx := tenant.WithTenantID(context.Background(), "acme")
			got := authz.Authorize(ctx, tt.subject, "kv", "read")
			if tt.admitted && got != nil {
				t.Fatalf("Authorize = %v, want the target's allow", got)
			}
			if !tt.admitted && !errors.Is(got, errInner) {
				t.Fatalf("Authorize = %v, want the inner refusal", got)
			}
			// The policy allows kv:read and nothing else.
			if got := authz.Authorize(ctx, tt.subject, "kv", "write"); !errors.Is(got, errInner) {
				t.Fatalf("Authorize kv:write = %v, want the inner refusal", got)
			}
		})
	}
}

// TestCrossTenantService_Deny shows that a deny needs no such care: whatever
// names the principal, in the target's policies or the platform's, refuses it
// even beside the target's allow.
func TestCrossTenantService_Deny(t *testing.T) {
	deny := func(tenantID string, selector SubjectSelector) *Policy {
		p := selecting(tenantID, selector)
		p.Metadata.Name = "deny"
		p.Spec.Rules[0].Effect = EffectDeny
		return p
	}
	services := func(entries ...string) SubjectSelector { return SubjectSelector{Services: entries} }
	tests := []struct {
		name   string
		policy *Policy
		denied bool
	}{
		{"with its tenant", deny("acme", services(homeBilling)), true},
		{"with its tenant by the system tenant", deny(tenantid.System, services(homeBilling)), true},
		{"by its bare name", deny("acme", services("billing")), true},
		{"by any", deny("acme", SubjectSelector{Any: true}), true},
		{"with another tenant", deny("acme", services("spiffe://third/svc/billing")), false},
		{"by its own tenant", deny("home", services(homeBilling)), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			authz, err := Decorate(answering{err: errInner},
				WithPolicies([]*Policy{servicePolicy("acme", EffectAllow, homeBilling), tt.policy}),
				WithServiceResolver(stubServices{records: crossTenantRecords()}))
			if err != nil {
				t.Fatal(err)
			}
			got := authz.Authorize(tenant.WithTenantID(context.Background(), "acme"),
				auth.NewServicePrincipal("billing", "home", nil), "kv", "read")
			var denied *PolicyDeniedError
			if errors.As(got, &denied) != tt.denied || (!tt.denied && got != nil) {
				t.Fatalf("Authorize = %v, want denied %v", got, tt.denied)
			}
		})
	}
}

// TestCrossTenantService_UnreadableRecordRefuses covers the two ways the
// record is not to be had: the read fails, and no resolver is wired.
func TestCrossTenantService_UnreadableRecordRefuses(t *testing.T) {
	down := errors.New("store down")
	policies := []*Policy{servicePolicy("acme", EffectAllow, homeBilling)}
	ctx := tenant.WithTenantID(context.Background(), "acme")
	home := auth.NewServicePrincipal("billing", "home", nil)

	// The inner authorizer admits, so only the failed read refuses.
	failing, err := Decorate(answering{}, WithPolicies(policies), WithServiceResolver(stubServices{err: down}))
	if err != nil {
		t.Fatal(err)
	}
	var evalErr *EvaluationError
	if got := failing.Authorize(ctx, home, "kv", "read"); !errors.As(got, &evalErr) || !errors.Is(got, down) {
		t.Fatalf("Authorize = %v, want EvaluationError wrapping the resolver's error", got)
	}
	unwired, err := Decorate(answering{err: errInner}, WithPolicies(policies))
	if err != nil {
		t.Fatal(err)
	}
	if got := unwired.Authorize(ctx, home, "kv", "read"); !errors.Is(got, errInner) {
		t.Fatalf("Authorize without a resolver = %v, want the inner refusal", got)
	}
}

// TestCrossTenantService_NothingImplied shows that an allow of users:create
// carries the capability report to the target's own principal and not to a
// foreign one.
func TestCrossTenantService_NothingImplied(t *testing.T) {
	policy := servicePolicy("acme", EffectAllow, homeBilling, "billing")
	policy.Spec.Rules[0].Resources = []string{permission.Resource(permission.UsersCreate)}
	policy.Spec.Rules[0].Actions = []string{permission.Action(permission.UsersCreate)}
	authz, err := Decorate(answering{err: errInner}, WithPolicies([]*Policy{policy}),
		WithServiceResolver(stubServices{records: crossTenantRecords()}))
	if err != nil {
		t.Fatal(err)
	}
	ctx := tenant.WithTenantID(context.Background(), "acme")
	resource, action := permission.Resource(permission.AdminCapabilities), permission.Action(permission.AdminCapabilities)
	if got := authz.Authorize(ctx, auth.NewServicePrincipal("billing", "acme", nil), resource, action); got != nil {
		t.Fatalf("the target's own principal = %v, want the implied allow", got)
	}
	foreign := auth.NewServicePrincipal("billing", "home", nil)
	if got := authz.Authorize(ctx, foreign, permission.Resource(permission.UsersCreate), permission.Action(permission.UsersCreate)); got != nil {
		t.Fatalf("users:create = %v, want the target's allow", got)
	}
	if got := authz.Authorize(ctx, foreign, resource, action); !errors.Is(got, errInner) {
		t.Fatalf("a foreign principal = %v, want the inner refusal", got)
	}
}

// TestEvaluate_ServiceInItsOwnTenant covers Evaluate, whose target is the
// subject's own tenant.
func TestEvaluate_ServiceInItsOwnTenant(t *testing.T) {
	e := NewPolicyEvaluator()
	e.services = stubServices{records: crossTenantRecords()}
	if err := e.AddPolicies(servicePolicy("home", EffectAllow, homeBilling)); err != nil {
		t.Fatal(err)
	}
	resp, err := e.Evaluate(context.Background(), &CheckRequest{
		Subject:  Subject{ID: "qrdb-service:billing", TenantID: "home", Authenticated: true},
		Resource: "kv", Action: "read",
	})
	if err != nil || !resp.Allowed {
		t.Fatalf("Evaluate = %+v, %v; want allowed", resp, err)
	}
}
