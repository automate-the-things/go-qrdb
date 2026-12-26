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

package quic

import (
	"encoding/json"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// The binding set decodes from the server's camelCase JSON in full, expired
// ones included (go-qrdb#535). Decoded from JSON rather than built as a struct
// so the field names on the wire are what is asserted.
func TestWireToUser_DecodesCertBindings(t *testing.T) {
	var w userWireResponse
	if err := json.Unmarshal([]byte(`{"id":1,"certBindings":[
		{"thumbprint":"AAAA","kind":"spki_thumbprint"},
		{"thumbprint":"BBBB","kind":"full_cert_fingerprint","notAfter":"2020-01-01T00:00:00Z"}]}`), &w); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	out := wireToUser(&w)
	want := []transport.CertBinding{
		{Thumbprint: "AAAA", Kind: "spki_thumbprint"},
		{Thumbprint: "BBBB", Kind: "full_cert_fingerprint", NotAfter: "2020-01-01T00:00:00Z"},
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

func TestWireToUser_NoCertBindingsIsNil(t *testing.T) {
	if out := wireToUser(&userWireResponse{ID: 1}); out.CertBindings != nil {
		t.Fatalf("CertBindings = %+v, want nil", out.CertBindings)
	}
}
