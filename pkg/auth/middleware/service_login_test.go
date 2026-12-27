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

package middleware

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/forward"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// svcLogin is the service principal these tests log in as. An admin account
// of the same subject exists in the user store (dlgMiddleware).
var svcLogin = auth.ServiceLogin{TenantID: "acme", PrincipalID: "sp-1", CredentialID: "cred-1", Name: dlgPrincipal}

func svcServices() *authtest.Services {
	return &authtest.Services{Logins: map[string]auth.ServiceLogin{svcLogin.CredentialID: svcLogin}}
}

// requireServiceCaller fails unless id is svcLogin's identity with no
// authority of its own.
func requireServiceCaller(t *testing.T, id *auth.Identity) {
	t.Helper()
	got, ok := auth.ServiceLoginOf(id)
	if !ok || got != svcLogin || id.Subject != auth.ServicePrincipalSubjectPrefix+svcLogin.Name || id.TenantID != "acme" {
		t.Fatalf("identity = %+v, want the service principal in acme", id)
	}
	if len(id.Roles) != 0 || len(id.Groups) != 0 || len(id.RoleBindings) != 0 || len(id.Attributes) != 0 ||
		len(id.ScopePermissions) != 0 || id.TenantOwner || id.UserID != 0 {
		t.Fatalf("identity = %+v, want no authority and no account", id)
	}
}

// TestServiceLogin_AdmittedWithoutAnAccount: a service principal is admitted
// as itself, never as the account of the same name, holds no permission, not
// even the identity-gated ones, and its decisions name its record.
func TestServiceLogin_AdmittedWithoutAnAccount(t *testing.T) {
	presented := authtest.ServiceIdentity(t, svcLogin)
	// Whatever an authenticator left on the identity does not survive.
	presented.Roles = []string{"admin"}
	presented.Groups = []string{"ops"}
	presented.Attributes = map[string]string{"clearance": "top"}
	presented.TenantOwner = true
	logger := &mockAuditLogger{}
	m := dlgMiddleware(t, &mockAuthenticator{name: "mtls"}, WithAuditLogger(logger), WithServiceCredentials(svcServices()))

	ctx, id, err := m.finalizeIdentity(t.Context(), presented, knownMethod(auth.MethodMTLS))
	if err != nil {
		t.Fatalf("finalizeIdentity: %v", err)
	}
	requireServiceCaller(t, id)
	if tenant.FromContext(ctx) != "acme" {
		t.Fatalf("context tenant = %q, want acme", tenant.FromContext(ctx))
	}
	for _, perm := range []permission.Permission{permission.KVGet, permission.IdentityGated} {
		if err := m.authorize(ctx, id, perm); !errors.Is(err, auth.ErrUnauthorized) {
			t.Fatalf("%s: %v, want ErrUnauthorized", perm, err)
		}
	}
	if len(logger.entries) != 2 {
		t.Fatalf("%d audit entries, want 2", len(logger.entries))
	}
	for _, e := range logger.entries {
		if e.TenantID != "acme" || e.Metadata[servicePrincipalAuditKey] != "sp-1" || e.Metadata[serviceCredentialAuditKey] != "cred-1" {
			t.Fatalf("audit entry = %+v, want the record and the credential", e)
		}
	}
}

// TestForwardedService_LeaderReadsTheRecord: a service principal's request a
// peer forwarded is served as that principal, from the leader's own read.
func TestForwardedService_LeaderReadsTheRecord(t *testing.T) {
	n := newDLGNode(t)
	m := dlgMiddleware(t, &mockAuthenticator{name: "mtls", err: auth.ErrNoPeerCertificate}, WithServiceCredentials(svcServices()))

	ctx, err := n.forward(t, m, n.assertion(authtest.ServiceIdentity(t, svcLogin)))
	if err != nil {
		t.Fatalf("AuthenticateQUICOnBehalf: %v", err)
	}
	id := auth.IdentityFromContext(ctx)
	requireServiceCaller(t, id)
	if !isOnBehalfIdentity(id) || id.Metadata["forwarder_nodeid"] != obNodeID {
		t.Fatalf("metadata = %v, want on-behalf from %s", id.Metadata, obNodeID)
	}
}

// wrongTenant answers with a record of another tenant than it was asked for.
type wrongTenant struct{ *authtest.Services }

func (wrongTenant) ServiceByCredential(context.Context, string, string, string) (auth.ServiceLogin, error) {
	login := svcLogin
	login.TenantID = "globex"
	return login, nil
}

// TestForwardedService_Refused: no forwarded service login is served that the
// leader's own record does not prove, and none becomes another identity.
func TestForwardedService_Refused(t *testing.T) {
	n := newDLGNode(t)
	for name, tc := range map[string]struct {
		services auth.ServiceCredentials
		mutate   func(a *forward.CallerAssertion)
		// unavailable is set where the leader could not decide.
		unavailable bool
	}{
		"no records on the leader":  {},
		"credential removed":        {services: &authtest.Services{}},
		"another tenant's record":   {services: wrongTenant{svcServices()}},
		"record could not be read":  {services: &authtest.Services{Err: errors.New("store down")}, unavailable: true},
		"asserted name differs":     {services: svcServices(), mutate: func(a *forward.CallerAssertion) { a.Subject += "-2" }},
		"asserted tenant differs":   {services: svcServices(), mutate: func(a *forward.CallerAssertion) { a.TenantID = "globex" }},
		"asserted record differs":   {services: svcServices(), mutate: func(a *forward.CallerAssertion) { a.ServicePrincipalID = "sp-2" }},
		"no record":                 {services: svcServices(), mutate: func(a *forward.CallerAssertion) { a.ServicePrincipalID = "" }},
		"no credential":             {services: svcServices(), mutate: func(a *forward.CallerAssertion) { a.ServiceCredentialID = "" }},
		"only the subject":          {services: svcServices(), mutate: func(a *forward.CallerAssertion) { a.ServicePrincipalID, a.ServiceCredentialID = "", "" }},
		"claims a holder profile":   {services: svcServices(), mutate: func(a *forward.CallerAssertion) { a.HolderProfile = "custodian" }},
		"also carries a delegation": {services: svcServices(), mutate: func(a *forward.CallerAssertion) { a.Delegation = "AAAA" }},
	} {
		t.Run(name, func(t *testing.T) {
			m := dlgMiddleware(t, &mockAuthenticator{name: "mtls", err: auth.ErrNoPeerCertificate}, WithServiceCredentials(tc.services))
			a := n.assertion(authtest.ServiceIdentity(t, svcLogin))
			if tc.mutate != nil {
				tc.mutate(&a)
			}
			ctx, err := n.forward(t, m, a)
			if err == nil {
				t.Fatalf("admitted as %+v, want refused", auth.IdentityFromContext(ctx))
			}
			var unread *auth.ServiceLoginUnavailableError
			if errors.As(err, &unread) != tc.unavailable {
				t.Fatalf("err = %v, unavailable must be %v", err, tc.unavailable)
			}
		})
	}
}
