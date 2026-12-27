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
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TestRevalidate_ServiceRefusedAtEveryDecision: a service principal admitted
// once is refused at each later decision and admission when its record no
// longer admits it or cannot be read, audited where the decision is audited,
// while another caller goes on.
func TestRevalidate_ServiceRefusedAtEveryDecision(t *testing.T) {
	decisions := map[string]struct {
		decide  func(*AuthMiddleware, context.Context, *auth.Identity) error
		audited bool
	}{
		"authorize": {audited: true, decide: func(m *AuthMiddleware, ctx context.Context, id *auth.Identity) error {
			return m.authorize(ctx, id, permission.KVGet)
		}},
		"AuthorizeTenantTarget": {audited: true, decide: func(m *AuthMiddleware, ctx context.Context, _ *auth.Identity) error {
			return m.AuthorizeTenantTarget(ctx, "acme", permission.KVGet)
		}},
		"AuthorizeCrossTenantRead": {audited: true, decide: func(m *AuthMiddleware, ctx context.Context, _ *auth.Identity) error {
			_, err := m.AuthorizeCrossTenantRead(ctx, "globex", permission.UsersRead)
			return err
		}},
		"FilterTenantList": {decide: func(m *AuthMiddleware, ctx context.Context, _ *auth.Identity) error {
			_, err := m.FilterTenantList(ctx, []tenant.TenantInfo{{ID: "acme"}})
			return err
		}},
		"EvaluateAuthorization": {decide: func(m *AuthMiddleware, ctx context.Context, _ *auth.Identity) error {
			_, err := m.EvaluateAuthorization(ctx, nil, "kv", "get")
			return err
		}},
		"AdmitIdentity": {decide: func(m *AuthMiddleware, ctx context.Context, id *auth.Identity) error {
			return m.AdmitIdentity(ctx, id)
		}},
		"AdmitStream": {decide: func(m *AuthMiddleware, ctx context.Context, id *auth.Identity) error {
			_, err := m.AdmitStream(ctx, id)
			return err
		}},
	}
	readFailed := errors.New("store down")
	changes := map[string]struct {
		change func(*authtest.Services)
		want   error
	}{
		"disabled or deleted": {func(s *authtest.Services) { delete(s.Logins, svcLogin.CredentialID) }, auth.ErrServiceLoginRefused},
		"record unreadable":   {func(s *authtest.Services) { s.Err = readFailed }, readFailed},
	}
	for name, d := range decisions {
		for change, c := range changes {
			t.Run(name+"/"+change, func(t *testing.T) {
				services := svcServices()
				sink := &mockAuditLogger{}
				m := dlgMiddleware(t, &mockAuthenticator{name: "mtls"}, WithAuditLogger(sink), WithServiceCredentials(services))
				ctx, id, err := m.finalizeIdentity(t.Context(), authtest.ServiceIdentity(t, svcLogin), knownMethod(auth.MethodMTLS))
				if err != nil {
					t.Fatalf("finalizeIdentity: %v", err)
				}
				if err := d.decide(m, ctx, id); errors.Is(err, c.want) {
					t.Fatalf("before the change = %v, already the refusal", err)
				}
				c.change(services)
				before := len(sink.entries)
				if err := d.decide(m, ctx, id); !errors.Is(err, c.want) {
					t.Fatalf("after the change = %v, want %v", err, c.want)
				}
				if d.audited && len(sink.entries) != before+1 {
					t.Fatalf("%d audit records for the refusal, want one", len(sink.entries)-before)
				}
				other := &auth.Identity{Subject: "alice", TenantID: "acme", Roles: []string{"admin"}}
				if err := d.decide(m, auth.WithIdentity(tenant.WithTenantID(t.Context(), "acme"), other), other); errors.Is(err, c.want) {
					t.Fatalf("another caller = %v, want it to go on", err)
				}
			})
		}
	}
}

// TestRevalidate_NoRecordsRefusesAService: a node that reads no service
// records vouches for none.
func TestRevalidate_NoRecordsRefusesAService(t *testing.T) {
	m := dlgMiddleware(t, &mockAuthenticator{name: "mtls"}, WithAuditLogger(&mockAuditLogger{}))
	if err := m.AdmitIdentity(t.Context(), authtest.ServiceIdentity(t, svcLogin)); !errors.Is(err, auth.ErrServiceLoginRefused) {
		t.Fatalf("AdmitIdentity = %v, want the login refusal", err)
	}
}
