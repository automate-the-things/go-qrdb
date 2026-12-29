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
	"fmt"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// stubServices answers from records, or with err for every read. reads, when
// set, counts them.
type stubServices struct {
	records map[string]ServiceRecord
	err     error
	reads   *int
}

func (s stubServices) ResolveService(_ context.Context, tenantID, name string) (ServiceRecord, error) {
	var inactive *feature.NotActiveError
	if errors.As(s.err, &inactive) {
		return ServiceRecord{}, s.err
	}
	if name == "" {
		return ServiceRecord{}, nil
	}
	if s.reads != nil {
		*s.reads++
	}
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
		{"allow by a marked record id", EffectAllow, "id:id-billing", service("billing", "acme"), false},
		{"deny by a marked record id", EffectDeny, "id:id-billing", service("billing", "acme"), false},
		{"allow by a bare record id", EffectAllow, "id-billing", service("billing", "acme"), false},
		{"allow by a name that is another's id", EffectAllow, "id-billing", service("id-billing", "acme"), true},
		{"allow by subject", EffectAllow, "qrdb-service:billing", service("billing", "acme"), true},
		{"allow for another service", EffectAllow, "billing", service("retired", "acme"), false},
		{"allow without a record", EffectAllow, "ghost", service("ghost", "acme"), false},
		{"allow for a disabled record", EffectAllow, "retired", service("retired", "acme"), false},
		{"allow for the same name of another tenant", EffectAllow, "billing", service("billing", "other"), false},
		{"allow for a user of that name", EffectAllow, "billing", &auth.Identity{Subject: "billing", TenantID: "acme"}, false},
		{"deny by name", EffectDeny, "billing", service("billing", "acme"), true},
		{"deny without a record", EffectDeny, "ghost", service("ghost", "acme"), true},
		{"deny for a disabled record", EffectDeny, "retired", service("retired", "acme"), true},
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

// TestServiceSubjects_SystemPolicyCrossTenant: a policy of the system tenant
// alone admits no service into a tenant other than its own, however it selects
// its subjects; its deny applies there.
func TestServiceSubjects_SystemPolicyCrossTenant(t *testing.T) {
	records := map[string]ServiceRecord{
		tenantid.System + "/ops": {ID: "id-ops", Active: true},
		"acme/billing":           {ID: "id-billing", Active: true},
	}
	ops := auth.NewServicePrincipal("ops", tenantid.System, nil)
	billing := auth.NewServicePrincipal("billing", "acme", nil)
	user := &auth.Identity{Subject: "7", TenantID: "acme"}
	everyone := func(tenantID string) *Policy {
		p := servicePolicy(tenantID, EffectAllow)
		p.Spec.Subjects = SubjectSelector{Authenticated: true}
		return p
	}
	tests := []struct {
		name    string
		policy  *Policy
		subject *auth.Identity
		target  string
		want    bool
	}{
		{"named, in its own tenant", servicePolicy(tenantid.System, EffectAllow, "ops"), ops, tenantid.System, true},
		{"named, in another tenant", servicePolicy(tenantid.System, EffectAllow, "ops"), ops, "acme", false},
		{"everyone, a service in its own tenant", everyone(tenantid.System), billing, "acme", true},
		{"everyone, a service in another tenant", everyone(tenantid.System), billing, "other", false},
		{"everyone, the system tenant's service in another tenant", everyone(tenantid.System), ops, "acme", false},
		{"everyone, by the target tenant's own policy", everyone("other"), billing, "other", true},
		{"everyone, a user in another tenant", everyone(tenantid.System), user, "other", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			authz, err := Decorate(answering{err: errInner}, WithPolicies([]*Policy{tt.policy}), WithServiceResolver(stubServices{records: records}))
			if err != nil {
				t.Fatal(err)
			}
			got := authz.Authorize(tenant.WithTenantID(context.Background(), tt.target), tt.subject, "kv", "read")
			if tt.want && got != nil || !tt.want && !errors.Is(got, errInner) {
				t.Fatalf("Authorize = %v, want allowed %v", got, tt.want)
			}
		})
	}
	deny, err := Decorate(answering{}, WithPolicies([]*Policy{servicePolicy(tenantid.System, EffectDeny, "ops")}), WithServiceResolver(stubServices{records: records}))
	if err != nil {
		t.Fatal(err)
	}
	var denied *PolicyDeniedError
	if got := deny.Authorize(tenant.WithTenantID(context.Background(), "acme"), ops, "kv", "read"); !errors.As(got, &denied) {
		t.Fatalf("a system deny in another tenant = %v, want PolicyDeniedError", got)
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

// TestServiceSubjects_ImplyingAllow: an allow of users:create, which implies
// admin:capabilities, decides that report under the same rules: by the active
// record, with a failed read refusing, and without one where the policy names
// another service.
func TestServiceSubjects_ImplyingAllow(t *testing.T) {
	down := errors.New("store down")
	active := stubServices{records: map[string]ServiceRecord{"acme/billing": {ID: "id-billing", Active: true}}}
	tests := []struct {
		name     string
		entry    string
		services stubServices
		want     error
	}{
		{"an active record", "billing", active, nil},
		{"no record", "billing", stubServices{}, errInner},
		{"an unreadable record", "billing", stubServices{err: down}, down},
		{"another service, unreadable", "shipping", stubServices{err: down}, errInner},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			policy := servicePolicy("acme", EffectAllow, tt.entry)
			policy.Spec.Rules[0].Actions, policy.Spec.Rules[0].Resources = []string{"create"}, []string{"users"}
			authz, err := Decorate(answering{err: errInner}, WithPolicies([]*Policy{policy}), WithServiceResolver(tt.services))
			if err != nil {
				t.Fatal(err)
			}
			ctx := tenant.WithTenantID(context.Background(), "acme")
			if got := authz.Authorize(ctx, auth.NewServicePrincipal("billing", "acme", nil), "admin", "capabilities"); !errors.Is(got, tt.want) {
				t.Fatalf("Authorize = %v, want %v", got, tt.want)
			}
		})
	}
}

// TestServiceSubjects_BeforeActivation: while a member of the cluster does not
// match by records, an existing policy decides as it did without them.
func TestServiceSubjects_BeforeActivation(t *testing.T) {
	inactive := stubServices{err: fmt.Errorf("resolve: %w", &feature.NotActiveError{Feature: "f"})}
	active := stubServices{records: map[string]ServiceRecord{}}
	billing := auth.NewServicePrincipal("billing", "acme", nil)
	user := &auth.Identity{Subject: "7", TenantID: "acme"}
	everyone := servicePolicy(tenantid.System, EffectAllow)
	everyone.Spec.Subjects = SubjectSelector{Authenticated: true}
	tests := []struct {
		name          string
		policy        *Policy
		subject       *auth.Identity
		target        string
		before, after bool
	}{
		{"allow by subject", servicePolicy("acme", EffectAllow, "qrdb-service:billing"), billing, "acme", true, false},
		{"allow by name", servicePolicy("acme", EffectAllow, "billing"), billing, "acme", false, false},
		{"allow by a system policy in another tenant", servicePolicy(tenantid.System, EffectAllow, "qrdb-service:billing"), billing, "other", true, false},
		{"allow for everyone in another tenant", everyone, billing, "other", true, false},
		{"allow for a user", servicePolicy("acme", EffectAllow, "7"), user, "acme", true, false},
		{"deny by subject", servicePolicy("acme", EffectDeny, "qrdb-service:billing"), billing, "acme", true, true},
		{"deny by name", servicePolicy("acme", EffectDeny, "billing"), billing, "acme", false, true},
	}
	for _, tt := range tests {
		for resolver, want := range map[*stubServices]bool{&inactive: tt.before, &active: tt.after} {
			inner := answering{}
			if tt.policy.Spec.Rules[0].Effect == EffectAllow {
				inner.err = errInner
			}
			authz, err := Decorate(inner, WithPolicies([]*Policy{tt.policy}), WithServiceResolver(*resolver))
			if err != nil {
				t.Fatal(err)
			}
			got := authz.Authorize(tenant.WithTenantID(context.Background(), tt.target), tt.subject, "kv", "read")
			var denied *PolicyDeniedError
			applied := errors.As(got, &denied)
			if inner.err != nil {
				applied = got == nil
			} else if got != nil && !applied {
				t.Fatalf("%s: Authorize = %v", tt.name, got)
			}
			if applied != want {
				t.Errorf("%s, active %v: policy applied = %v (%v), want %v", tt.name, resolver == &active, applied, got, want)
			}
		}
	}
}

// TestServiceSubjects_DenyOutlivesTheRecord: a service whose record is deleted
// can still call, so the deny that names it stays in force.
func TestServiceSubjects_DenyOutlivesTheRecord(t *testing.T) {
	services := stubServices{records: map[string]ServiceRecord{"acme/billing": {ID: "id-billing", Active: true}}}
	authz, err := Decorate(answering{}, WithPolicies([]*Policy{servicePolicy("acme", EffectDeny, "billing")}), WithServiceResolver(services))
	if err != nil {
		t.Fatal(err)
	}
	ctx := tenant.WithTenantID(context.Background(), "acme")
	id := auth.NewServicePrincipal("billing", "acme", nil)
	for _, state := range []string{"with the record", "after its deletion"} {
		var denied *PolicyDeniedError
		if got := authz.Authorize(ctx, id, "kv", "read"); !errors.As(got, &denied) {
			t.Errorf("%s: Authorize = %v, want PolicyDeniedError", state, got)
		}
		delete(services.records, "acme/billing")
	}
}

// TestServiceSubjects_ReadOnlyWhereItDecides: the record is read, once, only
// for a request that a policy naming the service in its own tenant would allow.
// Every other request is decided with the store down as without the policy.
func TestServiceSubjects_ReadOnlyWhereItDecides(t *testing.T) {
	down := errors.New("store down")
	billing := auth.NewServicePrincipal("billing", "acme", nil)
	everyone := servicePolicy("acme", EffectAllow)
	everyone.Spec.Subjects = SubjectSelector{Authenticated: true}
	byRole := servicePolicy("acme", EffectAllow, "billing")
	byRole.Spec.Subjects.Roles = []string{"reader"}
	named := servicePolicy("acme", EffectAllow, "billing")
	refused := servicePolicy("acme", EffectDeny, "billing")
	tests := []struct {
		name     string
		policies []*Policy
		action   string
		want     error
		denied   bool
		reads    int
	}{
		{name: "an allow of another service", policies: []*Policy{servicePolicy("acme", EffectAllow, "shipping")}, want: errInner},
		{name: "a deny of another service", policies: []*Policy{servicePolicy("acme", EffectDeny, "shipping")}, want: errInner},
		{name: "an allow of another operation", policies: []*Policy{named}, action: "write", want: errInner},
		{name: "an allow in another tenant than the service's", policies: []*Policy{servicePolicy(tenantid.System, EffectAllow, "billing")}, want: errInner},
		{name: "a deny by name", policies: []*Policy{refused}, denied: true},
		{name: "a deny beside an allow", policies: []*Policy{named, refused}, denied: true},
		{name: "an allow the service matches by its role too", policies: []*Policy{byRole}},
		{name: "an allow by name", policies: []*Policy{named}, want: down, reads: 1},
		{name: "two allows by name", policies: []*Policy{named, servicePolicy("acme", EffectAllow, "qrdb-service:billing")}, want: down, reads: 1},
		{name: "an allow by name before one for everyone", policies: []*Policy{named, everyone}, reads: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reads := 0
			authz, err := Decorate(answering{err: errInner}, WithPolicies(tt.policies), WithServiceResolver(stubServices{err: down, reads: &reads}))
			if err != nil {
				t.Fatal(err)
			}
			id, action := *billing, tt.action
			id.Roles = []string{"reader"}
			if action == "" {
				action = "read"
			}
			got := authz.Authorize(tenant.WithTenantID(context.Background(), "acme"), &id, "kv", action)
			var denied *PolicyDeniedError
			if errors.As(got, &denied) != tt.denied || !tt.denied && !errors.Is(got, tt.want) {
				t.Errorf("Authorize = %v, want %v, denied %v", got, tt.want, tt.denied)
			}
			if reads != tt.reads {
				t.Errorf("the record was read %d times, want %d", reads, tt.reads)
			}
		})
	}
}

// TestServiceSubjects_ActivationWithoutARead: whether the cluster matches by
// records is asked with no name. A failure to tell refuses the call.
func TestServiceSubjects_ActivationWithoutARead(t *testing.T) {
	down := errors.New("gate down")
	authz, err := Decorate(answering{}, WithPolicies([]*Policy{servicePolicy("acme", EffectDeny, "billing")}), WithServiceResolver(gateDown{down}))
	if err != nil {
		t.Fatal(err)
	}
	ctx := tenant.WithTenantID(context.Background(), "acme")
	if got := authz.Authorize(ctx, auth.NewServicePrincipal("billing", "acme", nil), "kv", "read"); !errors.Is(got, down) {
		t.Fatalf("Authorize = %v, want the gate's error", got)
	}
}

// gateDown cannot tell whether the cluster matches by records.
type gateDown struct{ err error }

func (g gateDown) ResolveService(_ context.Context, _, name string) (ServiceRecord, error) {
	if name == "" {
		return ServiceRecord{}, g.err
	}
	return ServiceRecord{ID: "id-" + name, Active: true}, nil
}
