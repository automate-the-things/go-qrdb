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
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// provedLogin is the record of one credential.
type provedLogin struct {
	auth.ServiceCredentials
	login auth.ServiceLogin
}

func (p provedLogin) ServiceByCredential(context.Context, string, string, string) (auth.ServiceLogin, error) {
	return p.login, nil
}

func loggedIn(t *testing.T, login auth.ServiceLogin) *auth.Identity {
	t.Helper()
	id, err := auth.ForwardedServiceLogin(t.Context(), provedLogin{login: login}, login.TenantID, login.PrincipalID, login.CredentialID)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// TestServiceSubjects_AnotherTenant: a service principal reaches another
// tenant only by a policy of that tenant that names its record. A system
// policy, or one for every caller, does not open the tenant to it.
func TestServiceSubjects_AnotherTenant(t *testing.T) {
	records := stubServices{records: map[string]ServiceRecord{
		tenantid.System + "/ops": {ID: "id-ops", Active: true},
		"acme/ops":               {ID: "id-acme-ops", Active: true},
	}}
	everyone := func(tenantID string) *Policy {
		p := servicePolicy(tenantID, EffectAllow)
		p.Spec.Subjects = SubjectSelector{Any: true}
		return p
	}
	authenticated := func(tenantID string) *Policy {
		p := servicePolicy(tenantID, EffectAllow)
		p.Spec.Subjects = SubjectSelector{Authenticated: true}
		return p
	}
	system := auth.ServiceLogin{TenantID: tenantid.System, PrincipalID: "id-ops", CredentialID: "c", Name: "ops"}
	acme := auth.ServiceLogin{TenantID: "acme", PrincipalID: "id-acme-ops", CredentialID: "c", Name: "ops"}
	for name, tc := range map[string]struct {
		login    auth.ServiceLogin
		policies []*Policy
		target   string
		allowed  bool
	}{
		"system policy naming it":         {system, []*Policy{servicePolicy(tenantid.System, EffectAllow, "ops")}, "globex", false},
		"system policy naming its record": {system, []*Policy{servicePolicy(tenantid.System, EffectAllow, "id-ops")}, "globex", false},
		"system policy for everyone":      {system, []*Policy{everyone(tenantid.System)}, "globex", false},
		"system policy for logins":        {system, []*Policy{authenticated(tenantid.System)}, "globex", false},
		"tenant service, system policy":   {acme, []*Policy{authenticated(tenantid.System)}, "globex", false},
		"tenant service, its own policy":  {acme, []*Policy{servicePolicy("acme", EffectAllow, "ops")}, "globex", false},
		"target policy for everyone":      {system, []*Policy{everyone("globex")}, "globex", false},
		"target policy with its name":     {system, []*Policy{servicePolicy("globex", EffectAllow, "ops")}, "globex", false},
		"target policy with its record":   {system, []*Policy{servicePolicy("globex", EffectAllow, "id-ops")}, "globex", true},
		"target allows, target denies":    {system, []*Policy{servicePolicy("globex", EffectAllow, "id-ops"), servicePolicy("globex", EffectDeny, "ops")}, "globex", false},
		"target allows, system denies":    {system, []*Policy{servicePolicy("globex", EffectAllow, "id-ops"), servicePolicy(tenantid.System, EffectDeny, "ops")}, "globex", false},
		"its own tenant, own policy":      {acme, []*Policy{servicePolicy("acme", EffectAllow, "ops")}, "acme", true},
		"its own tenant, for logins":      {acme, []*Policy{authenticated("acme")}, "acme", true},
		"the system tenant, own policy":   {system, []*Policy{servicePolicy(tenantid.System, EffectAllow, "ops")}, tenantid.System, true},
	} {
		t.Run(name, func(t *testing.T) {
			authz, err := Decorate(answering{err: errInner}, WithPolicies(tc.policies), WithServiceResolver(records))
			if err != nil {
				t.Fatal(err)
			}
			err = authz.Authorize(tenant.WithTenantID(context.Background(), tc.target), loggedIn(t, tc.login), "kv", "read")
			if (err == nil) != tc.allowed {
				t.Fatalf("Authorize = %v, allowed must be %v", err, tc.allowed)
			}
		})
	}
}

// TestServiceSubjects_ReplacedRecord: a name deleted and taken again is another
// principal, so the login of the first is refused, whatever the policies and
// the inner authorizer say of the name.
func TestServiceSubjects_ReplacedRecord(t *testing.T) {
	first := auth.ServiceLogin{TenantID: "acme", PrincipalID: "id-first", CredentialID: "c", Name: "billing"}
	ctx := tenant.WithTenantID(context.Background(), "acme")
	for name, records := range map[string]map[string]ServiceRecord{
		"taken again": {"acme/billing": {ID: "id-second", Active: true}},
		"deleted":     {},
	} {
		t.Run(name, func(t *testing.T) {
			authz, err := Decorate(answering{}, WithPolicies([]*Policy{servicePolicy("acme", EffectAllow, "billing")}),
				WithServiceResolver(stubServices{records: records}))
			if err != nil {
				t.Fatal(err)
			}
			err = authz.Authorize(ctx, loggedIn(t, first), "kv", "read")
			var replaced *serviceReplacedError
			if !errors.As(err, &replaced) || !errors.Is(err, auth.ErrUnauthorized) {
				t.Fatalf("Authorize = %v, want the replaced principal refused", err)
			}
		})
	}
}
