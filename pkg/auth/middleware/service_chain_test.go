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
	"encoding/base64"
	"errors"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// failingDirectory cannot say whether a tenant exists.
type failingDirectory struct{ err error }

func (d failingDirectory) TenantExists(context.Context, string) (bool, error) { return false, d.err }

// TestServiceVerdictEndsTheChain: a service credential that was refused, or
// could not be judged, ends authentication. The peer's own mapped account is
// tried only when the request presented no service credential.
func TestServiceVerdictEndsTheChain(t *testing.T) {
	down := errors.New("store down")
	basic := func(client, secret string) context.Context {
		return auth.WithHTTPAuthorization(t.Context(), "Basic "+base64.StdEncoding.EncodeToString([]byte(client+":"+secret)))
	}
	bound := &authtest.Services{Logins: map[string]auth.ServiceLogin{"acme/cred-1": {
		TenantID: "acme", PrincipalID: "sp-1", CredentialID: "acme/cred-1", Name: dlgPrincipal,
	}}}
	for name, tc := range map[string]struct {
		ctx         context.Context
		first       auth.Authenticator
		peer        bool
		unavailable bool
	}{
		"wrong secret":        {ctx: basic("acme/cred-1", "wrong"), first: auth.NewServiceCredentialAuthenticator(bound, nil)},
		"unbound credential":  {ctx: basic("acme/gone", authtest.ServiceSecret), first: auth.NewServiceCredentialAuthenticator(bound, nil)},
		"failed lookup":       {ctx: basic("acme/cred-1", authtest.ServiceSecret), first: auth.NewServiceCredentialAuthenticator(&authtest.Services{Err: down}, nil), unavailable: true},
		"failed directory":    {ctx: basic("acme/cred-1", authtest.ServiceSecret), first: auth.NewServiceCredentialAuthenticator(bound, failingDirectory{down}), unavailable: true},
		"refused certificate": {ctx: t.Context(), first: &mockAuthenticator{name: "mtls", err: &auth.ServiceLoginRefusedError{Reason: "not bound"}}},
		"no credential":       {ctx: t.Context(), first: auth.NewServiceCredentialAuthenticator(bound, nil), peer: true},
	} {
		t.Run(name, func(t *testing.T) {
			users := newSystemConfinedUserStore(t)
			createUser(t, users, tenantid.System, "sam", []string{"operator"})
			peer := &mockAuthenticator{name: "local-peer", identity: &auth.Identity{Subject: "sam", TenantID: tenantid.System}}
			m := newTestMiddleware(&mockAuthorizer{}, WithAuthenticator(tc.first), WithAuthenticator(peer), WithUserService(users))
			_, _, err := m.Authenticate(tc.ctx)
			if asked := peer.calls.Load() > 0; asked != tc.peer {
				t.Fatalf("peer mapping asked = %v, want %v (err %v)", asked, tc.peer, err)
			}
			if tc.peer {
				if err != nil {
					t.Fatalf("Authenticate = %v, want the peer admitted", err)
				}
				return
			}
			var unavailable *auth.ServiceLoginUnavailableError
			if errors.As(err, &unavailable) != tc.unavailable || errors.Is(err, auth.ErrServiceLoginRefused) == tc.unavailable {
				t.Fatalf("Authenticate = %v, unavailable must be %v", err, tc.unavailable)
			}
		})
	}
}

// TestServiceMethodIsNoAccountMethod: a user account logs in with no service
// credential, so its policy cannot name that method.
func TestServiceMethodIsNoAccountMethod(t *testing.T) {
	m := New(&mockAuthorizer{}, WithAuthenticator(auth.NewServiceCredentialAuthenticator(&authtest.Services{}, nil)),
		WithAuthenticator(&mockAuthenticator{name: "embedder"}))
	if m.IsAuthMethod(auth.MethodServiceCredential) || slices.Contains(m.AuthMethods(), auth.MethodServiceCredential) {
		t.Fatalf("AuthMethods = %v, must not hold %s", m.AuthMethods(), auth.MethodServiceCredential)
	}
	if !m.IsAuthMethod("embedder") {
		t.Fatal("an embedder's own method left the vocabulary")
	}
}
