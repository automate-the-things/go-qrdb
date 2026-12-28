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
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

type stubServices struct {
	records map[string]ServiceRecord
	err     error
}

func (s stubServices) ResolveService(_ context.Context, tenantID, name string) (ServiceRecord, error) {
	return s.records[tenantID+"/"+name], s.err
}

func servicePolicy(tenantID string, effect Effect, services ...string) *Policy {
	return &Policy{
		APIVersion: "abac.quicbaas.io/v1",
		Kind:       "Policy",
		Metadata:   PolicyMetadata{Name: "svc", Tenant: tenantID},
		Spec: PolicySpec{
			Subjects: SubjectSelector{Services: services},
			Rules:    []Rule{{Name: "r", Effect: effect, Actions: []string{"read"}, Resources: []string{"kv"}}},
		},
	}
}

// answering is an inner authorizer that returns err for every call.
type answering struct{ err error }

func (a answering) Authorize(context.Context, *auth.Identity, string, string) error { return a.err }

var errInner = errors.New("inner refused")

func TestServiceSubjects(t *testing.T) {
	records := map[string]ServiceRecord{
		"acme/billing": {ID: "id-billing", Active: true},
		"acme/retired": {ID: "id-retired"},
		// A service whose name is the identifier of another's record.
		"acme/id-billing": {ID: "id-namesake", Active: true},
		"other/billing":   {ID: "id-other", Active: true},
	}
	service := func(name, tenantID string) *auth.Identity { return auth.NewServicePrincipal(name, tenantID, nil) }
	tests := []struct {
		name    string
		effect  Effect
		entry   string
		subject *auth.Identity
		matches bool
	}{
		{"allow by name", EffectAllow, "billing", service("billing", "acme"), true},
		{"allow by record id", EffectAllow, "id:id-billing", service("billing", "acme"), true},
		{"allow by a bare record id", EffectAllow, "id-billing", service("billing", "acme"), false},
		{"allow by id for a service of that name", EffectAllow, "id:id-billing", service("id-billing", "acme"), false},
		{"allow by a name that is another's id", EffectAllow, "id-billing", service("id-billing", "acme"), true},
		{"deny by id for a service of that name", EffectDeny, "id:id-billing", service("id-billing", "acme"), false},
		{"allow by subject", EffectAllow, "qrdb-service:billing", service("billing", "acme"), true},
		{"allow for another service", EffectAllow, "billing", service("retired", "acme"), false},
		{"allow without a record", EffectAllow, "ghost", service("ghost", "acme"), false},
		{"allow for a disabled record", EffectAllow, "retired", service("retired", "acme"), false},
		{"allow for the same name of another tenant", EffectAllow, "billing", service("billing", "other"), false},
		{"allow by id for another tenant", EffectAllow, "id:id-other", service("billing", "other"), false},
		{"allow for a user of that name", EffectAllow, "billing", &auth.Identity{Subject: "billing", TenantID: "acme"}, false},
		{"deny by name", EffectDeny, "billing", service("billing", "acme"), true},
		{"deny without a record", EffectDeny, "ghost", service("ghost", "acme"), true},
		{"deny for a disabled record", EffectDeny, "retired", service("retired", "acme"), true},
		{"deny by a disabled record's id", EffectDeny, "id:id-retired", service("retired", "acme"), true},
		{"deny for another service", EffectDeny, "retired", service("billing", "acme"), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// The inner answer is the opposite of the rule's, so the result
			// tells whether the rule applied.
			inner := answering{}
			if tt.effect == EffectAllow {
				inner.err = errInner
			}
			authz, err := Decorate(inner, WithLiveReload(), WithServiceResolver(stubServices{records: records}))
			if err != nil {
				t.Fatal(err)
			}
			// Through a reload, so the reloaded evaluator is shown to resolve.
			if err := authz.(PolicyReloader).Reload([]*Policy{servicePolicy("acme", tt.effect, tt.entry)}); err != nil {
				t.Fatal(err)
			}
			got := authz.Authorize(tenant.WithTenantID(context.Background(), "acme"), tt.subject, "kv", "read")
			var denied *PolicyDeniedError
			switch {
			case tt.effect == EffectAllow && tt.matches && got != nil:
				t.Fatalf("Authorize = %v, want the policy's allow", got)
			case tt.effect == EffectAllow && !tt.matches && !errors.Is(got, errInner):
				t.Fatalf("Authorize = %v, want the inner refusal", got)
			case tt.effect == EffectDeny && tt.matches != errors.As(got, &denied):
				t.Fatalf("Authorize = %v, want denied by policy %v", got, tt.matches)
			}
		})
	}
}

func TestServiceSubjects_NoResolver(t *testing.T) {
	id := auth.NewServicePrincipal("billing", "acme", nil)
	ctx := tenant.WithTenantID(context.Background(), "acme")
	allow, err := Decorate(answering{err: errInner}, WithPolicies([]*Policy{servicePolicy("acme", EffectAllow, "billing")}))
	if err != nil {
		t.Fatal(err)
	}
	if got := allow.Authorize(ctx, id, "kv", "read"); !errors.Is(got, errInner) {
		t.Fatalf("allow without a resolver = %v, want the inner refusal", got)
	}
	deny, err := Decorate(answering{}, WithPolicies([]*Policy{servicePolicy("acme", EffectDeny, "billing")}))
	if err != nil {
		t.Fatal(err)
	}
	var denied *PolicyDeniedError
	if got := deny.Authorize(ctx, id, "kv", "read"); !errors.As(got, &denied) {
		t.Fatalf("deny without a resolver = %v, want PolicyDeniedError", got)
	}
}

func TestServiceSubjects_ResolverErrorRefuses(t *testing.T) {
	down := errors.New("store down")
	policies := []*Policy{servicePolicy("acme", EffectAllow, "billing")}
	authz, err := Decorate(answering{}, WithPolicies(policies), WithServiceResolver(stubServices{err: down}))
	if err != nil {
		t.Fatal(err)
	}
	ctx := tenant.WithTenantID(context.Background(), "acme")
	var evalErr *EvaluationError
	got := authz.Authorize(ctx, auth.NewServicePrincipal("billing", "acme", nil), "kv", "read")
	if !errors.As(got, &evalErr) || !errors.Is(got, down) {
		t.Fatalf("Authorize = %v, want EvaluationError wrapping the resolver's error", got)
	}
	// A user is no service, so the failing resolver is not asked.
	if got := authz.Authorize(ctx, &auth.Identity{Subject: "7", TenantID: "acme"}, "kv", "read"); got != nil {
		t.Fatalf("a user with a failing service resolver = %v, want the inner answer", got)
	}
}
