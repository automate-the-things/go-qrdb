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

package mcp

import (
	"encoding/json"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// The MCP server now projects CertBindings through user.WireCertBindings
// before marshaling (go-qrdb#192/#197), exactly as REST and QUIC do, rather
// than marshaling the domain *user.User directly. The kind therefore arrives
// as its wire label, not pkg/user's ordinal, and a non-expiring binding's
// notAfter is already omitted rather than the zero time.Time's
// 0001-01-01T00:00:00Z (go-qrdb#535's fix, now shared by this transport too).
func TestServerUserToTransport_DecodesCertBindings(t *testing.T) {
	var in serverUser
	if err := json.Unmarshal([]byte(`{"id":1,"certBindings":[
		{"thumbprint":"AAAA","kind":"spki_thumbprint"},
		{"thumbprint":"BBBB","kind":"full_cert_fingerprint","notAfter":"2020-01-01T00:00:00Z"},
		{"thumbprint":"CCCC","kind":"piv_attested","notAfter":"2030-06-01T12:34:56Z"},
		{"thumbprint":"DDDD","kind":"unknown(7)"}]}`), &in); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	out := serverUserToTransport(&in)
	want := []transport.CertBinding{
		{Thumbprint: "AAAA", Kind: "spki_thumbprint"},
		{Thumbprint: "BBBB", Kind: "full_cert_fingerprint", NotAfter: "2020-01-01T00:00:00Z"},
		{Thumbprint: "CCCC", Kind: "piv_attested", NotAfter: "2030-06-01T12:34:56Z"},
		// A kind this client does not know is reported as unknown, in the same
		// spelling every other transport uses for it.
		{Thumbprint: "DDDD", Kind: "unknown(7)"},
	}
	if len(out.CertBindings) != len(want) {
		t.Fatalf("CertBindings = %+v, want %+v", out.CertBindings, want)
	}
	for i := range want {
		if out.CertBindings[i] != want[i] {
			t.Errorf("CertBindings[%d] = %+v, want %+v", i, out.CertBindings[i], want[i])
		}
	}
}

func TestServerUserToTransport_NoCertBindingsIsNil(t *testing.T) {
	if out := serverUserToTransport(&serverUser{ID: 1}); out.CertBindings != nil {
		t.Fatalf("CertBindings = %+v, want nil", out.CertBindings)
	}
}
