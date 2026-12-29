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
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

func httpOBMiddleware(direct *mockAuthenticator) *AuthMiddleware {
	stored := &user.User{ID: obAliceID, Username: "alice", TenantID: "acme", Lifecycle: user.LifecycleActive, RoleIDs: []string{"kv-writer"}}
	// This file is about on-behalf forwarding, not auth.mtls_binding_policy
	// (go-qrdb#517/#548): alice has no enrolled certificate binding, and
	// under the default MTLSBindingRequired that refuses every cert login
	// for her, including the ordinary (non-forwarded) chain these tests
	// also exercise. MTLSBindingEnrolled is the documented explicit
	// opt-out for an account policy was never meant to gate here.
	return newTestMiddleware(&capturingAuthorizer{}, WithAuthenticator(direct), WithUserService(&mockUserServicer{user: stored}),
		WithMTLSBindingPolicy(auth.MTLSBindingEnrolled))
}

// TestAuthenticateHTTP_ForwardedRequestIsTheCaller: a request a cluster node
// forwarded authenticates as the asserted caller, marked on-behalf, and its
// body is still there for the handler.
func TestAuthenticateHTTP_ForwardedRequestIsTheCaller(t *testing.T) {
	cert, key := obNodeCert(t, obNodeID)
	body := []byte(`{"jsonrpc":"2.0","method":"tools/call"}`)
	r := buildOnBehalfRequest(t, cert, key, obAliceSubject, "acme", obNodeID, time.Now(), body, http.MethodPost, "/mcp")
	m := httpOBMiddleware(&mockAuthenticator{name: "mtls", err: auth.ErrNoPeerCertificate})

	ctx, id, err := m.AuthenticateHTTP(r.Context(), httptest.NewRecorder(), r)
	if err != nil || id == nil || id.Subject != obAliceSubject || !IsOnBehalf(id) || !IsOnBehalf(auth.IdentityFromContext(ctx)) {
		t.Fatalf("AuthenticateHTTP = %+v, %v; want alice, on-behalf", id, err)
	}
	if got, _ := io.ReadAll(r.Body); string(got) != string(body) {
		t.Fatalf("body after authentication = %q; want it restored", got)
	}
}

// TestAuthenticateHTTP_AnyOtherRequestRunsTheChain: no assertion, the chain
// authenticates; a tampered one is refused, never downgraded to the chain.
func TestAuthenticateHTTP_AnyOtherRequestRunsTheChain(t *testing.T) {
	direct := &mockAuthenticator{name: "mtls", identity: &auth.Identity{Subject: "alice", TenantID: "acme"}}
	m := httpOBMiddleware(direct)
	r := httptest.NewRequest(http.MethodPost, "/mcp", nil)
	if _, id, err := m.AuthenticateHTTP(r.Context(), httptest.NewRecorder(), r); err != nil || id == nil || IsOnBehalf(id) {
		t.Fatalf("AuthenticateHTTP without an assertion = %+v, %v; want the chain's caller", id, err)
	}

	cert, key := obNodeCert(t, obNodeID)
	r = buildOnBehalfRequest(t, cert, key, obAliceSubject, "acme", obNodeID, time.Now(), []byte("signed"), http.MethodPost, "/mcp")
	r.Body = io.NopCloser(strings.NewReader("swapped"))
	if _, _, err := m.AuthenticateHTTP(r.Context(), httptest.NewRecorder(), r); err == nil {
		t.Fatal("a forwarded request whose body was swapped authenticated")
	}
	if IsOnBehalf(nil) {
		t.Fatal("no identity is on-behalf")
	}
}
