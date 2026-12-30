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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/forward"
)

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
