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

package rest

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/forward"
)

// TestForwardToLeader_ServiceSecretStaysOnThisNode: the leader gets a service
// login's assertion and not its Authorization header, whose secret logs in
// again. A user's header is forwarded.
func TestForwardToLeader_ServiceSecretStaysOnThisNode(t *testing.T) {
	const secret = "Basic c3AtMTpzZWNyZXQ="
	for name, c := range map[string]struct {
		caller *auth.Identity
		want   string
	}{
		"service login": {caller: authtest.ServiceIdentity(t, auth.ServiceLogin{TenantID: "acme", PrincipalID: "sp-1", CredentialID: "cred-1", Name: "billing"})},
		"user":          {caller: &auth.Identity{Subject: "alice", TenantID: "acme"}, want: secret},
	} {
		t.Run(name, func(t *testing.T) {
			got := make(chan http.Header, 1)
			leader := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				got <- r.Header.Clone()
				w.WriteHeader(http.StatusNoContent)
			}))
			t.Cleanup(leader.Close)
			srv, _ := newForwardServer(t)
			orig := requestWithCaller(http.MethodPut, "/kv/foo", []byte("x"), c.caller)
			orig.Header.Set("Authorization", secret)
			orig.Header.Set("X-QRDB-Database", "orders")

			rec := httptest.NewRecorder()
			srv.forwardToLeader(rec, orig, leader.URL, []byte("x"))
			if rec.Code != http.StatusNoContent {
				t.Fatalf("forward = %d %s, want 204", rec.Code, rec.Body)
			}
			seen := <-got
			if auths := seen.Values("Authorization"); strings.Join(auths, ",") != c.want {
				t.Errorf("the leader got Authorization %q, want %q", auths, c.want)
			}
			if seen.Get(forward.HeaderAssertion) == "" || seen.Get("X-QRDB-Database") != "orders" {
				t.Errorf("the leader got %v, want the assertion and the database scope", seen)
			}
			if orig.Header.Get("Authorization") != secret {
				t.Error("the client's own request lost its header")
			}
		})
	}
}

// TestAttachOnBehalfAssertion_ServicePrincipal: a service principal's request
// is forwarded with its record and credential named, and not at all by a node
// that cannot sign it: the leader would authorize it as the node.
func TestAttachOnBehalfAssertion_ServicePrincipal(t *testing.T) {
	caller := authtest.ServiceIdentity(t, auth.ServiceLogin{TenantID: "acme", PrincipalID: "sp-1", CredentialID: "cred-1", Name: "billing"})
	orig := requestWithCaller(http.MethodPut, "/kv/foo", []byte("x"), caller)
	fwd, _ := http.NewRequest(http.MethodPut, "https://leader/kv/foo", nil)
	srv, _ := newForwardServer(t)
	if err := srv.attachOnBehalfAssertion(fwd, orig, []byte("x")); err != nil {
		t.Fatalf("attachOnBehalfAssertion: %v", err)
	}
	raw, err := base64.StdEncoding.DecodeString(fwd.Header.Get(forward.HeaderAssertion))
	if err != nil {
		t.Fatalf("decode assertion: %v", err)
	}
	var a forward.CallerAssertion
	if err := json.Unmarshal(raw, &a); err != nil {
		t.Fatalf("unmarshal assertion: %v", err)
	}
	if a.Subject != caller.Subject || a.TenantID != "acme" || a.ServicePrincipalID != "sp-1" || a.ServiceCredentialID != "cred-1" {
		t.Fatalf("assertion %s does not name the service principal's record", raw)
	}

	srv.forwardSigner = failingSigner{srv.forwardSigner}
	unsigned := NewServer(&mockKVService{}, &mockAdminService{}, "127.0.0.1:0", WithLeaderForwarding(NewPeerAdminRegistry("63002")))
	for name, s := range map[string]*Server{"signing fails": srv, "no signing identity": unsigned} {
		fwd, _ := http.NewRequest(http.MethodPut, "https://leader/kv/foo", nil)
		var refused *UnsignedForwardRefusedError
		if err := s.attachOnBehalfAssertion(fwd, orig, []byte("x")); !errors.As(err, &refused) || refused.Subject != caller.Subject {
			t.Fatalf("%s: err = %v, want *UnsignedForwardRefusedError", name, err)
		}
	}
}
