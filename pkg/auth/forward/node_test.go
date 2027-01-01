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

package forward

import (
	"crypto/tls"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

// TestSignCaller_AssertsTheCallerAndKeepsAHolderAHolder: the signed assertion
// verifies for the binding and names the caller; a holder's carries its
// profile.
func TestSignCaller_AssertsTheCallerAndKeepsAHolderAHolder(t *testing.T) {
	cert, key := nodeCert(t, tdom, nodeID)
	now := time.Now()
	b := RPCBinding("grpc", "/qrdb.v1.QRDBService/Put", []byte("payload"))
	for name, tc := range map[string]struct {
		caller  *auth.Identity
		profile string
	}{
		"user":   {caller: &auth.Identity{Subject: "alice", TenantID: "acme"}},
		"holder": {caller: &auth.Identity{Subject: "c1", TenantID: "acme", Metadata: map[string]string{auth.HolderProfileMetadataKey: "custodian"}}, profile: "custodian"},
	} {
		ab, sb, err := SignCaller(tc.caller, b, key, nodeID, now)
		if err != nil {
			t.Fatalf("%s: SignCaller = %v", name, err)
		}
		got, err := VerifyBinding(ab, sb, cert, tdom, now, b)
		if err != nil || got.Subject != tc.caller.Subject || got.TenantID != "acme" || got.HolderProfile != tc.profile {
			t.Errorf("%s: verified %+v, %v; want %s/acme profile %q", name, got, err, tc.caller.Subject, tc.profile)
		}
	}
}

// TestSignCaller_RefusesToSignForNobodyOrAsNobody: no caller, or no node
// identity, is a typed refusal, never an assertion.
func TestSignCaller_RefusesToSignForNobodyOrAsNobody(t *testing.T) {
	_, key := nodeCert(t, tdom, nodeID)
	b := RPCBinding("grpc", "/m", nil)
	for name, call := range map[string]func() (string, string, error){
		"nil caller":    func() (string, string, error) { return SignCaller(nil, b, key, nodeID, time.Now()) },
		"empty subject": func() (string, string, error) { return SignCaller(&auth.Identity{}, b, key, nodeID, time.Now()) },
		"no key": func() (string, string, error) {
			return SignCaller(&auth.Identity{Subject: "a"}, b, nil, nodeID, time.Now())
		},
		"no node id": func() (string, string, error) {
			return SignCaller(&auth.Identity{Subject: "a"}, b, key, "", time.Now())
		},
	} {
		ab, sb, err := call()
		var unsigned *ForwardUnsignedError
		if !errors.As(err, &unsigned) || ab != "" || sb != "" || unsigned.Error() == "" {
			t.Errorf("%s: SignCaller = %q, %q, %v; want *ForwardUnsignedError", name, ab, sb, err)
		}
	}
}

// TestNodeIdentity_ReadsTheNodeCertificate: the signer and SPIFFE node id
// come from the static certificate or the client-certificate callback.
func TestNodeIdentity_ReadsTheNodeCertificate(t *testing.T) {
	cert, key := nodeCert(t, tdom, nodeID)
	tc := tls.Certificate{Certificate: [][]byte{cert.Raw}, PrivateKey: key}
	parsed := tc
	parsed.Leaf = cert
	for name, cfg := range map[string]*tls.Config{
		"static":         {Certificates: []tls.Certificate{tc}},
		"already parsed": {Certificates: []tls.Certificate{parsed}},
		"callback":       {GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &tc, nil }},
	} {
		if s, id := NodeIdentity(cfg); s == nil || id != nodeID {
			t.Errorf("%s: NodeIdentity = %v, %q; want the node key and %q", name, s, id, nodeID)
		}
	}
	for name, cfg := range map[string]*tls.Config{
		"no certificate":       {},
		"no key":               {Certificates: []tls.Certificate{{Certificate: [][]byte{cert.Raw}}}},
		"unparseable leaf":     {Certificates: []tls.Certificate{{Certificate: [][]byte{[]byte("junk")}, PrivateKey: key}}},
		"empty chain":          {Certificates: []tls.Certificate{{PrivateKey: key}}},
		"key that cannot sign": {Certificates: []tls.Certificate{{Certificate: [][]byte{cert.Raw}, PrivateKey: "not a key"}}},
		"callback failing": {GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			return nil, errors.New("no certificate")
		}},
	} {
		if s, id := NodeIdentity(cfg); s != nil || id != "" {
			t.Errorf("%s: NodeIdentity = %v, %q; want nothing", name, s, id)
		}
	}
	// A certificate with no node SAN signs but names no node: such a node
	// cannot sign an assertion a peer would honor.
	ucert, ukey := userCert(t)
	if s, id := NodeIdentity(&tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{ucert.Raw}, PrivateKey: ukey}}}); s == nil || id != "" {
		t.Errorf("a certificate with no node SAN = %v, %q; want its key and no node id", s, id)
	}
}
