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

package service

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// registrationTenants is a TenantGetter whose records the test sets.
type registrationTenants map[string]*tenant.TenantInfo

func (r registrationTenants) GetTenant(_ context.Context, id string) (*tenant.TenantInfo, error) {
	if info, ok := r[id]; ok {
		return info, nil
	}
	return nil, tenant.ErrTenantNotFound
}

func newRegistrationFixture(t *testing.T, nodeDefault tenant.RegistrationMode, gate RegistrationGate) (*invitationFixture, *RegistrationService) {
	t.Helper()
	f := newInvitationFixture(t)
	f.svc.tenants = registrationTenants{
		"acme": {ID: "acme", Status: tenant.StatusActive, RegistrationMode: tenant.RegistrationModeOpen},
		"beta": {ID: "beta", Status: tenant.StatusActive},
	}
	return f, NewRegistrationService(RegistrationDeps{Invitations: f.svc, NodeDefault: nodeDefault, Gate: gate})
}

type fakeGate struct {
	calls    int
	decision RegistrationDecision
	err      error
}

func (g *fakeGate) AdmitRegistration(context.Context, RegistrationRequest) (RegistrationDecision, error) {
	g.calls++
	return g.decision, g.err
}

func TestRegister_AnOpenTenantCreatesAnActiveAccountWithOnlyTheUserRole(t *testing.T) {
	f, svc := newRegistrationFixture(t, tenant.RegistrationModeInviteOnly, nil)
	res, err := svc.Register(context.Background(), &RegistrationRequest{TenantID: "acme", Username: "alice", CSRPEM: newOwnCSR(t)})
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	if res.Pending || res.Certificate == nil || len(res.Certificate.CertPEM) == 0 || res.TenantID != "acme" {
		t.Fatalf("result = %+v, want an active account with a certificate", res)
	}
	u := f.account(t, "acme", res.UserID)
	if !u.CanAuthenticate() {
		t.Fatalf("lifecycle = %q, want active", u.Lifecycle)
	}
	if want := role.SystemRoleID("acme", role.RoleNameUser); len(u.RoleIDs) != 1 || u.RoleIDs[0] != want {
		t.Fatalf("roles = %v, want exactly [%s]", u.RoleIDs, want)
	}
	if len(u.CertBindings) != 1 || u.CertBindings[0].Thumbprint != res.Certificate.Thumbprint {
		t.Fatalf("cert bindings = %+v, want the issued certificate", u.CertBindings)
	}
	ev := f.findAuditEvent(ActionUserRegistered)
	if ev == nil || ev.TenantID != "acme" || ev.Attributes["pending"] != false {
		t.Fatalf("audit %s = %+v", ActionUserRegistered, ev)
	}
	if enr := f.findAuditEvent(ActionCertEnroll); enr == nil || enr.Attributes["via"] != "registration" {
		t.Fatalf("audit %s = %+v, want via registration", ActionCertEnroll, enr)
	}
}

func TestRegister_ClosedTenantsAllGetTheSameError(t *testing.T) {
	_, svc := newRegistrationFixture(t, tenant.RegistrationModeInviteOnly, nil)
	inv := svc.inv.tenants.(registrationTenants)
	inv["off"] = &tenant.TenantInfo{ID: "off", Status: tenant.StatusSuspended, RegistrationMode: tenant.RegistrationModeOpen}
	inv["legacy"] = &tenant.TenantInfo{ID: "legacy", RegistrationMode: tenant.RegistrationModeOpen}
	inv[tenantid.System] = &tenant.TenantInfo{ID: tenantid.System, Status: tenant.StatusActive, RegistrationMode: tenant.RegistrationModeOpen}
	for _, tid := range []string{"beta", "nope", "off", "legacy", tenantid.System, "BAD ID!"} {
		_, err := svc.Register(context.Background(), &RegistrationRequest{TenantID: tid, Username: "eve", CSRPEM: newOwnCSR(t)})
		if !errors.Is(err, ErrRegistrationClosed) || err.Error() != ErrRegistrationClosed.Error() {
			t.Errorf("tenant %q: err = %v, want exactly ErrRegistrationClosed", tid, err)
		}
	}
}

func TestRegister_TheNodeDefaultGovernsATenantWithNoModeOfItsOwn(t *testing.T) {
	f, svc := newRegistrationFixture(t, tenant.RegistrationModeOpen, nil)
	if _, err := svc.Register(context.Background(), &RegistrationRequest{TenantID: "beta", Username: "bob", CSRPEM: newOwnCSR(t)}); err != nil {
		t.Fatalf("inheriting tenant under an open default: %v", err)
	}
	// A tenant's own invite_only beats an open default.
	f.svc.tenants.(registrationTenants)["beta"].RegistrationMode = tenant.RegistrationModeInviteOnly
	if _, err := svc.Register(context.Background(), &RegistrationRequest{TenantID: "beta", Username: "carol", CSRPEM: newOwnCSR(t)}); !errors.Is(err, ErrRegistrationClosed) {
		t.Fatalf("invite_only tenant under an open default: err = %v", err)
	}
}

func TestRegister_TheGateDeniesOrMakesPendingButCannotOpenATenant(t *testing.T) {
	ctx := context.Background()
	deny := &fakeGate{err: errors.New("captcha failed")}
	f, svc := newRegistrationFixture(t, tenant.RegistrationModeInviteOnly, deny)
	_, err := svc.Register(ctx, &RegistrationRequest{TenantID: "acme", Username: "dan", CSRPEM: newOwnCSR(t)})
	var denied *RegistrationDeniedError
	if !errors.As(err, &denied) || denied.Err == nil {
		t.Fatalf("denying gate: err = %v, want *RegistrationDeniedError", err)
	}
	if u, _ := f.users.GetUserByUsername(tenant.WithTenantID(ctx, "acme"), "acme", "dan"); u != nil {
		t.Fatalf("a denied registration created %+v", u)
	}

	// An invite_only tenant is refused before the gate is asked.
	open := &fakeGate{}
	svc.WithRegistrationGate(open)
	if _, err := svc.Register(ctx, &RegistrationRequest{TenantID: "beta", Username: "dan", CSRPEM: newOwnCSR(t)}); !errors.Is(err, ErrRegistrationClosed) || open.calls != 0 {
		t.Fatalf("gate on an invite_only tenant: err = %v calls = %d", err, open.calls)
	}

	svc.WithRegistrationGate(&fakeGate{decision: RegistrationDecision{Pending: true}})
	res, err := svc.Register(ctx, &RegistrationRequest{TenantID: "acme", Username: "erin", CSRPEM: newOwnCSR(t)})
	if err != nil || !res.Pending || res.Certificate != nil {
		t.Fatalf("pending gate: res = %+v err = %v", res, err)
	}
	u := f.account(t, "acme", res.UserID)
	if u.CanAuthenticate() || len(u.CertBindings) != 0 {
		t.Fatalf("pending account = %+v, want pending with no credential", u)
	}
}

func TestRegister_ValidatesTheRequest(t *testing.T) {
	_, svc := newRegistrationFixture(t, tenant.RegistrationModeInviteOnly, nil)
	for _, c := range []struct {
		req   *RegistrationRequest
		field string
	}{
		{nil, "tenant_id"},
		{&RegistrationRequest{Username: "x", CSRPEM: []byte("x")}, "tenant_id"},
		{&RegistrationRequest{TenantID: "acme", CSRPEM: []byte("x")}, "username"},
		{&RegistrationRequest{TenantID: "acme", Username: "x"}, "csr_pem"},
	} {
		var fe *InvitationFieldError
		if _, err := svc.Register(context.Background(), c.req); !errors.As(err, &fe) || fe.Field != c.field {
			t.Errorf("%+v: err = %v, want field %s", c.req, err, c.field)
		}
	}
	if _, err := svc.Register(context.Background(), &RegistrationRequest{TenantID: "acme", Username: "x", CSRPEM: []byte("not a csr")}); err == nil {
		t.Error("a malformed CSR was accepted")
	}
	var nc *CertEnrollmentNotConfiguredError
	if _, err := NewRegistrationService(RegistrationDeps{}).Register(context.Background(), &RegistrationRequest{}); !errors.As(err, &nc) {
		t.Errorf("unconfigured: err = %v", err)
	}
}

func TestRegister_AKeyAlreadyBoundIsRefused(t *testing.T) {
	_, svc := newRegistrationFixture(t, tenant.RegistrationModeInviteOnly, nil)
	csr := newOwnCSR(t)
	if _, err := svc.Register(context.Background(), &RegistrationRequest{TenantID: "acme", Username: "fay", CSRPEM: csr}); err != nil {
		t.Fatalf("first: %v", err)
	}
	var inUse *InvitationKeyInUseError
	if _, err := svc.Register(context.Background(), &RegistrationRequest{TenantID: "acme", Username: "gus", CSRPEM: csr}); !errors.As(err, &inUse) {
		t.Fatalf("reused key: err = %v, want *InvitationKeyInUseError", err)
	}
}
