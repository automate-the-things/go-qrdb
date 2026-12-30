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
	"crypto/x509"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// dlgRevocable answers whatever its switch says, so a test can revoke a
// delegation after the middleware admitted it.
type dlgRevocable struct{ revoked *atomic.Bool }

func (r dlgRevocable) IsCertRevoked(context.Context, *x509.Certificate) (bool, error) {
	return r.revoked.Load(), nil
}

func (r dlgRevocable) IsCertRevokedUncached(ctx context.Context, c *x509.Certificate) (bool, error) {
	return r.IsCertRevoked(ctx, c)
}

// TestRevalidateDelegation_RevokedAfterAdmissionIsRefusedAtEveryDecision: a
// delegated identity admitted once is verified again at each decision, so a
// revocation landing after admission refuses the next one with
// auth.ErrCertificateRevoked -- through authorize, AuthorizeTenantTarget and
// FilterTenantList alike, and audited where the decision is audited.
func TestRevalidateDelegation_RevokedAfterAdmissionIsRefusedAtEveryDecision(t *testing.T) {
	d := authtest.NewDelegation(t, dlgGrant)
	for name, decide := range map[string]func(*AuthMiddleware, context.Context, *auth.Identity) error{
		"authorize": func(m *AuthMiddleware, ctx context.Context, id *auth.Identity) error {
			return m.authorize(ctx, id, permission.KVGet)
		},
		"AuthorizeTenantTarget": func(m *AuthMiddleware, ctx context.Context, _ *auth.Identity) error {
			return m.AuthorizeTenantTarget(ctx, "acme", permission.KVGet)
		},
		"FilterTenantList": func(m *AuthMiddleware, ctx context.Context, _ *auth.Identity) error {
			_, err := m.FilterTenantList(ctx, []tenant.TenantInfo{{ID: "acme"}})
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			var revoked atomic.Bool
			sink := &mockAuditLogger{}
			m := dlgMiddleware(t, &mockAuthenticator{name: "mtls", err: auth.ErrNoPeerCertificate},
				WithAuditLogger(sink), WithDelegationVerifier(d.NewAuthenticator(auth.WithRevocationChecker(dlgRevocable{&revoked}))))
			ctx, id, err := m.AuthenticateDelegation(context.Background(), []*x509.Certificate{d.Certificate})
			if err != nil {
				t.Fatalf("AuthenticateDelegation: %v", err)
			}
			if err := decide(m, ctx, id); err != nil {
				t.Fatalf("before the revocation = %v; want allowed", err)
			}
			revoked.Store(true)
			before := len(sink.entries)
			if err := decide(m, ctx, id); !errors.Is(err, auth.ErrCertificateRevoked) {
				t.Fatalf("after the revocation = %v; want auth.ErrCertificateRevoked", err)
			}
			if name != "FilterTenantList" && len(sink.entries) != before+1 {
				t.Fatalf("%d audit records for the refusal; want one", len(sink.entries)-before)
			}
		})
	}
}

// TestRevalidateDelegation_OperatorIdentityAccessVerifiesAgain: access to
// another tenant's identity records is a decision of its own, so a delegation
// revoked after admission is refused there with auth.ErrCertificateRevoked.
// The refusal is on the platform trail alone: the caller proved no permission
// about the target tenant.
func TestRevalidateDelegation_OperatorIdentityAccessVerifiesAgain(t *testing.T) {
	d := authtest.NewDelegation(t, dlgGrant)
	var revoked atomic.Bool
	sink := &mockAuditLogger{}
	m := dlgMiddleware(t, &mockAuthenticator{name: "mtls", err: auth.ErrNoPeerCertificate},
		withOperatorTrails(sink), WithDelegationVerifier(d.NewAuthenticator(auth.WithRevocationChecker(dlgRevocable{&revoked}))))
	ctx, _, err := m.AuthenticateDelegation(context.Background(), []*x509.Certificate{d.Certificate})
	if err != nil {
		t.Fatalf("AuthenticateDelegation: %v", err)
	}
	revoked.Store(true)
	before := len(sink.entries)
	if _, err := m.AuthorizeOperatorIdentityAccess(ctx, "globex", permission.UsersReadTenant); !errors.Is(err, auth.ErrCertificateRevoked) {
		t.Fatalf("after the revocation = %v; want auth.ErrCertificateRevoked", err)
	}
	if got := len(sink.entries) - before; got != 1 {
		t.Fatalf("%d audit records for the refusal; want the platform trail's one", got)
	}
}

// TestRevalidateDelegation_RemovedPrincipalRefusedAtTheNextDecision: a
// principal taken off the node's accepted list after its identity was
// admitted is refused at that identity's next decision.
func TestRevalidateDelegation_RemovedPrincipalRefusedAtTheNextDecision(t *testing.T) {
	d := authtest.NewDelegation(t, dlgGrant)
	var removed atomic.Bool
	accepts := func(_ context.Context, principal string) (bool, error) {
		return principal == dlgPrincipal && !removed.Load(), nil
	}
	m := dlgMiddleware(t, &mockAuthenticator{name: "mtls", err: auth.ErrNoPeerCertificate},
		WithAuditLogger(&mockAuditLogger{}), WithDelegationVerifier(d.NewAuthenticator(auth.WithDelegatedPrincipals(accepts))))
	ctx, id, err := m.AuthenticateDelegation(context.Background(), []*x509.Certificate{d.Certificate})
	if err != nil {
		t.Fatalf("AuthenticateDelegation: %v", err)
	}
	if err := m.authorize(ctx, id, permission.KVGet); err != nil {
		t.Fatalf("while listed = %v; want allowed", err)
	}
	removed.Store(true)
	if err := m.authorize(ctx, id, permission.KVGet); !errors.Is(err, auth.ErrForeignDelegationPrincipal) {
		t.Fatalf("authorize after the removal = %v; want auth.ErrForeignDelegationPrincipal", err)
	}
	if err := m.AuthorizeTenantTarget(ctx, "acme", permission.KVGet); !errors.Is(err, auth.ErrForeignDelegationPrincipal) {
		t.Fatalf("AuthorizeTenantTarget after the removal = %v; want auth.ErrForeignDelegationPrincipal", err)
	}
}

// TestRevalidateDelegation_NoVerifierRefusesADelegatedIdentity: a node that
// accepts no delegations cannot vouch for one bound to the request by
// anything else, so the decision is refused rather than served unverified;
// an identity that carries no delegation is decided as before.
func TestRevalidateDelegation_NoVerifierRefusesADelegatedIdentity(t *testing.T) {
	d := authtest.NewDelegation(t, dlgGrant)
	m := dlgMiddleware(t, &mockAuthenticator{name: "mtls", err: auth.ErrNoPeerCertificate}, WithAuditLogger(&mockAuditLogger{}))

	err := m.revalidateDelegation(context.Background(), d.Identity(t))
	var refused *auth.DelegationRefusedError
	if !errors.As(err, &refused) || !errors.Is(err, auth.ErrForeignDelegationPrincipal) {
		t.Fatalf("revalidateDelegation without a verifier = %v; want the typed refusal", err)
	}
	if err := m.revalidateDelegation(context.Background(), &auth.Identity{Subject: "alice", TenantID: "acme"}); err != nil {
		t.Fatalf("revalidateDelegation of an undelegated identity = %v; want nil", err)
	}
}
