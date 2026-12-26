// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package clusterenroll

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

// TestJoinCSRHTTP_RefusesTheMember proves which members the enrolment client
// refuses in the handshake, before the CSR and the token are sent: one that
// cannot speak TLS 1.3, one whose key is not the pinned one, and, without a
// pin, one the system trust store does not verify.
func TestJoinCSRHTTP_RefusesTheMember(t *testing.T) {
	for _, tt := range []struct {
		name    string
		max     uint16
		pin     func(served string) string
		refused string // in the error; empty when the member is accepted
	}{
		{"pinned", 0, func(p string) string { return p }, ""},
		{"pinned, TLS 1.2 only", tls.VersionTLS12, func(p string) string { return p }, "protocol version"},
		{"another pin", 0, func(string) string { return strings.Repeat("ab", 32) }, "pin"},
		{"no pin, not in the system trust store", 0, func(string) string { return "" }, "certificate"},
		{"no pin, TLS 1.2 only", tls.VersionTLS12, func(string) string { return "" }, "protocol version"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var reached atomic.Bool
			srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				reached.Store(true)
				_ = json.NewEncoder(w).Encode(JoinResponse{CertPEM: []byte("leaf")})
			}))
			srv.TLS = &tls.Config{MinVersion: tls.VersionTLS12, MaxVersion: tt.max, NextProtos: Protocols}
			ServeProtocols(srv.Config)
			srv.StartTLS()
			t.Cleanup(srv.Close)

			opts := pinnedOptions(srv)
			opts.SPKIPin = tt.pin(opts.SPKIPin)
			_, csrDER := generateTestCSR(t)
			_, err := JoinCSRHTTP(context.Background(), opts, csrDER, "")
			if tt.refused == "" {
				if err != nil {
					t.Fatalf("the pinned member was refused: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(strings.ToLower(err.Error()), tt.refused) {
				t.Fatalf("error = %v, want a refusal naming %q", err, tt.refused)
			}
			var untrusted *tls.CertificateVerificationError
			if strings.HasSuffix(tt.name, "trust store") && !errors.As(err, &untrusted) {
				t.Fatalf("error = %v (%T), want *tls.CertificateVerificationError", err, err)
			}
			if reached.Load() {
				t.Fatal("the refused member's join handler was reached")
			}
		})
	}
}
